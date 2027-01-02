use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use anyhow::{Context, Result};
use colored::Colorize;
use dashmap::DashMap;
use petgraph::graph::NodeIndex;
use tracing::{debug, info};

use crate::config::types::{ResourceIndex, VariableConfig, WorkspaceConfig};
use crate::dag::resource_graph::{self, DagNode};
use crate::dag::walker::{DagWalker, NodeExecutor, NodeResult, NodeStatus};
use crate::provider::manager::ProviderManager;
use crate::provider::protocol::ApplyFailed;
use crate::state::backend::StateBackend;
use crate::state::models::RowWrite;

use super::journal::StateWriter;

pub use super::eval::{
    attributes_to_json, attributes_to_value, build_variable_defaults, check_output_preconditions,
    eval_expression, validate_locals, EvalContext, EvalScope, StateType,
};
use super::unknown::{contains_unknown, unknown_paths, UNKNOWN_SENTINEL};
use crate::cty::Value;

/// The action to take for a resource.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ResourceAction {
    Create,
    Update,
    Delete,
    Replace,
    Read,
    #[default]
    NoOp,
    /// Removed from state, not destroyed (a `removed` block without `destroy = true`).
    Forget,
}

impl std::fmt::Display for ResourceAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ResourceAction::Create => write!(f, "+"),
            ResourceAction::Update => write!(f, "~"),
            ResourceAction::Delete => write!(f, "-"),
            ResourceAction::Replace => write!(f, "-/+"),
            ResourceAction::Read => write!(f, "<="),
            ResourceAction::NoOp => write!(f, "(no changes)"),
            ResourceAction::Forget => write!(f, "."),
        }
    }
}

impl ResourceAction {
    /// The action as stored in state (`run_resources.action`, like `resource_history.action`).
    pub fn word(&self) -> &'static str {
        use crate::state::models::action;
        match self {
            ResourceAction::Create => action::CREATE,
            ResourceAction::Update => action::UPDATE,
            ResourceAction::Delete => action::DELETE,
            ResourceAction::Replace => action::REPLACE,
            ResourceAction::Read => action::READ,
            ResourceAction::NoOp => action::NOOP,
            ResourceAction::Forget => "forget",
        }
    }
}

/// A planned change for a single resource.
/// The nested blocks of each resource type a configuration uses, by mode (data sources:
/// `true`), provider (its registry address, `registry.terraform.io/hashicorp/aws`) and type.
pub type BlockShapes = HashMap<(bool, String, String), BTreeMap<String, BlockShape>>;

/// A nested block type of a provider schema: its nesting (1 single, 2 list, 3 set, 4 map,
/// 5 group) and its own nested blocks.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct BlockShape {
    pub nesting: i64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub blocks: BTreeMap<String, BlockShape>,
}

impl BlockShape {
    /// The nested block types of the schema `block` (its `block_types`), recursively.
    pub fn of(block: &serde_json::Value) -> BTreeMap<String, BlockShape> {
        let types = block.get("block_types").and_then(|b| b.as_array());
        (types.into_iter().flatten())
            .filter_map(|bt| {
                let name = bt.get("type_name")?.as_str()?.to_string();
                let shape = BlockShape {
                    nesting: bt.get("nesting").and_then(|n| n.as_i64()).unwrap_or(0),
                    blocks: bt.get("block").map(BlockShape::of).unwrap_or_default(),
                };
                Some((name, shape))
            })
            .collect()
    }
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct PlannedChange {
    pub address: String,
    pub action: ResourceAction,
    pub resource_type: String,
    pub provider_source: String,
    pub planned_state: Option<serde_json::Value>,
    pub prior_state: Option<serde_json::Value>,
    pub user_config: Option<serde_json::Value>,
    pub requires_replace: Vec<String>,
    pub planned_private: Vec<u8>,
    /// Provider private data for `prior_state` (stored, or from the refresh).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prior_private: Vec<u8>,
    /// Set on a deposed object's destroy (see `PlanSummary::deposed`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deposed: Option<DeposedRef>,
    /// Set when the stored state's schema version was older or unknown, or the refresh
    /// changed it: apply saves the prior state with this version even when nothing else
    /// changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upgraded_schema_version: Option<i32>,
    /// The provider schema's version of this resource type, which plan JSON reports for it
    /// (`None`: no schema).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_version: Option<i32>,
    /// Count index (0, 1, ...) or for_each key for indexed resources.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub index: Option<serde_json::Value>,
    /// Saved-mark paths shown as "(sensitive value)": the new marks, the stored ones, the
    /// schema's (a block's sensitive attributes each by its path), and values showing a
    /// sensitive variable's value (a display safety net only).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sensitive_attrs: Vec<String>,
    /// The marks apply saves with the new state: schema-sensitive attributes and the marked
    /// paths of the planned value (its configuration's, and a kept value's stored ones).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub new_sensitive: Vec<String>,
    /// The top-level attributes the provider schema marks sensitive (a block or nested
    /// attribute with any sensitive part counts whole).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schema_sensitive: Vec<String>,
    /// The nested blocks of the provider schema, by name, so a plan shows them as blocks.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub blocks: BTreeMap<String, BlockShape>,
    /// The top-level write-only attributes of the provider schema, shown as
    /// `(write-only attribute)`; their values are never in a plan or in state.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub write_only: Vec<String>,
    /// Schema marks an unchanged stored row lacks (imported from state written without
    /// `sensitive_attributes`): apply saves them, as OpenTofu does.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub missing_marks: Vec<String>,
    /// The marks an unchanged stored row is saved with instead of its own, quietly (no update
    /// planned, no provider call): they mark the same attributes, more precisely or with more
    /// inside them (`marks_only_precise`). Empty: the row's marks stay.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resave_marks: Vec<String>,
    /// Version of the stored row this change was planned from (`None`: not in state).
    /// Apply refuses to run the change if the row has changed since.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prior_version: Option<i64>,
    /// Fingerprint of the stored object this change was planned from (see
    /// [`StoredInstance::fingerprint`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prior_fingerprint: Option<u64>,
    /// Stored address this instance moves from (Terraform's implied move between `x` and
    /// `x[0]` when `count` is added or removed); apply rewrites it first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moved_from: Option<String>,
    /// The object a `moved` block moved to another resource type (MoveResourceState), which
    /// apply writes at `address` in place of the row at `moved_from`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moved_object: Option<MovedObject>,
    /// A replacement made create-new-then-destroy-old (`create_before_destroy`, set or
    /// propagated from a dependent): shown as `+/-`, JSON actions `["create", "delete"]`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub create_before_destroy: bool,
    /// A replacement that forgets the old object instead of destroying it (`lifecycle { destroy
    /// = false }`, OpenTofu 1.12's `ForgetThenCreate`): shown as `./+`, JSON actions
    /// `["forget", "create"]`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub forget_prior: bool,
    /// The `lifecycle { destroy = false }` an unchanged stored row is saved with, when it differs
    /// from the row's (as OpenTofu updates `skip_destroy` in state).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub save_skip_destroy: Option<bool>,
    /// The provider instance an unchanged stored row is saved with, when the configuration now
    /// gives it another (`provider` changed): OpenTofu records the provider of every instance
    /// it walks. No provider call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub save_provider: Option<String>,
    /// Why it is deleted, replaced or read during apply: OpenTofu's `action_reason` in plan
    /// JSON (`delete_because_no_module`, `replace_by_triggers`, ...), which the plan also
    /// shows under the change's header.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action_reason: Option<String>,
    /// An `import` block adopts the object at this address (no state row yet).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub importing: Option<Importing>,
    /// A refresh-only plan's refreshed object (action `NoOp`): apply writes it to state.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub refreshed: bool,
    /// With `refreshed`: the provider says the object is gone; apply removes its row.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub refreshed_gone: bool,
    /// A plan's refresh found the stored object (this, as stored) deleted outside oxid: it is
    /// planned anew, and plan JSON lists the deletion in `resource_drift`, as OpenTofu does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gone: Option<serde_json::Value>,
    /// A plan's refresh found the stored object (this, as stored) changed outside oxid: plan
    /// JSON lists the change in `resource_drift`, as OpenTofu does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drifted: Option<serde_json::Value>,
    /// The paths that held an ephemeral value (write-only paths once the sink check passed).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ephemeral_paths: Vec<String>,
}

/// What an `import` block imports: the provider's id of the object.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Importing {
    pub id: String,
}

/// How a plan is made: the positional arguments `plan` took, and the modes 0.10 adds.
/// The default is `oxid plan` with no flags (refresh on).
#[derive(Debug, Clone)]
pub struct PlanOptions {
    /// Read each object from its provider before planning (`-refresh`, default true).
    pub refresh: bool,
    /// `-refresh-only`: refresh, plan no infrastructure change.
    pub refresh_only: bool,
    /// `-destroy`.
    pub destroy: bool,
    /// `-target`: these and what they depend on (a destroy: what depends on them).
    pub targets: Vec<String>,
    /// `-exclude`: everything but these and what depends on them.
    pub excludes: Vec<String>,
    /// `-replace`: replace these instances even if nothing else would.
    pub replace: Vec<String>,
}

impl Default for PlanOptions {
    fn default() -> Self {
        Self {
            refresh: true,
            refresh_only: false,
            destroy: false,
            targets: Vec::new(),
            excludes: Vec::new(),
            replace: Vec::new(),
        }
    }
}

/// A `check` block's result: after plan and after apply.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CheckResult {
    /// `check.name`, with its module path (`module.a.check.name`).
    pub address: String,
    pub status: CheckStatus,
    /// The failed assertions' error messages.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failures: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CheckStatus {
    Pass,
    Fail,
    Unknown,
}

/// A warning collected while planning, printed once after the plan (OpenTofu's summary and
/// detail), such as a deprecated variable or output.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Warning {
    pub summary: String,
    pub detail: String,
}

/// A planned output change.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct PlannedOutput {
    pub name: String,
    pub action: ResourceAction,
    pub value_known: bool,
    /// The value, when known at plan time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<serde_json::Value>,
    /// `sensitive = true`, or stored sensitive (it stays so): never displayed, stored encrypted.
    #[serde(default)]
    pub sensitive: bool,
    /// The stored value it changes or removes (`sensitive`: either is).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prior: Option<serde_json::Value>,
    /// The cty type of a wholly known `value`, as plan JSON writes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_type: Option<serde_json::Value>,
}

/// Summary of a plan operation.
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct PlanSummary {
    pub changes: Vec<PlannedChange>,
    pub outputs: Vec<PlannedOutput>,
    pub creates: usize,
    pub updates: usize,
    pub deletes: usize,
    pub replaces: usize,
    pub no_ops: usize,
    /// Objects removed from state without being destroyed (`removed` blocks).
    #[serde(default)]
    pub forgets: usize,
    /// Variable values for JSON plan output.
    #[serde(default)]
    pub variables: std::collections::HashMap<String, serde_json::Value>,
    /// Terraform-compatible `configuration` section for JSON plan output.
    #[serde(default)]
    pub configuration: serde_json::Value,
    /// When the plan started: `plantimestamp()`, the same at apply.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_timestamp: Option<chrono::DateTime<chrono::Utc>>,
    /// Made with `-target`: it does not cover every configured instance.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub targeted: bool,
    /// The files functions read during the plan (`file()`, `templatefile()`, ...), path to
    /// SHA-256: apply refuses the plan if one changed since.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub files_read: std::collections::BTreeMap<String, String>,
    /// The planned changes of the managed resources a `count` / `for_each` was expanded from
    /// (design 0005): apply expands from them, also when `-target` left them out.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub expansion_values: Vec<PlannedChange>,
    /// Changes that import an object (`importing`).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub imports: usize,
    /// Reads of `check` blocks' scoped data sources, deferred to apply.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub check_reads: usize,
    /// Made with `-refresh-only`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub refresh_only: bool,
    /// The `check` blocks' results at plan.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub checks: Vec<CheckResult>,
    /// Deprecation warnings, deduplicated.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deprecations: Vec<Warning>,
    /// Deposed objects (imported from Terraform or OpenTofu state) this plan destroys, each a
    /// `Delete` of its address with `deposed` set: not in `changes`, which hold the current
    /// objects.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deposed: Vec<PlannedChange>,
    /// The ephemeral resource instances the plan walked (opened, or left to apply): plan JSON
    /// lists each, action `open`, never with a value.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ephemerals: Vec<PlannedEphemeral>,
}

/// An ephemeral resource instance of a plan: its address only, its result never kept.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PlannedEphemeral {
    pub address: String,
    pub provider_source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<serde_json::Value>,
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

impl PlanSummary {
    /// Instances this plan moves to another address.
    pub fn moves(&self) -> usize {
        self.changes
            .iter()
            .filter(|c| c.moved_from.is_some())
            .count()
    }

    /// Whether applying this plan changes anything (resources or addresses in state, imports,
    /// check reads, refreshed objects).
    pub fn has_changes(&self) -> bool {
        self.creates + self.updates + self.deletes + self.replaces + self.forgets + self.moves() > 0
            || self.imports + self.check_reads + self.deposed.len() > 0
            || self.changes.iter().any(|c| c.refreshed)
    }
}

impl std::fmt::Display for PlanSummary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if !self.has_changes() {
            write!(f, "No changes.")
        } else {
            // A replacement both adds and destroys, as Terraform counts it; one that forgets
            // the old object (`destroy = false`) adds and forgets, as OpenTofu 1.12.
            let forget_prior = self.changes.iter().filter(|c| c.forget_prior).count();
            // As OpenTofu: the imports first, only when there are some.
            match self.imports {
                0 => write!(f, "Plan: ")?,
                n => write!(f, "Plan: {n} to import, ")?,
            }
            write!(
                f,
                "{} to add, {} to change, {} to destroy",
                self.creates + self.replaces,
                self.updates,
                self.deletes + self.replaces - forget_prior + self.deposed.len()
            )?;
            // As OpenTofu: only when there is something to forget.
            match self.forgets + forget_prior {
                0 => write!(f, "."),
                n => write!(f, ", {n} to forget."),
            }
        }
    }
}

/// A deposed object of a plan: Terraform's key, its journal row and the schema version it was
/// saved with.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DeposedRef {
    pub key: String,
    pub op: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_version: Option<i32>,
}

/// Summary of an apply operation.
#[derive(Debug)]
pub struct ApplySummary {
    pub results: Vec<NodeResult>,
    pub added: usize,
    pub changed: usize,
    pub destroyed: usize,
    /// Removed from state without being destroyed (`removed` blocks, `lifecycle { destroy =
    /// false }`).
    pub forgotten: usize,
    /// Of `forgotten` by a destroy, those `lifecycle { destroy = false }` kept: OpenTofu 1.12
    /// fails such a destroy (`-suppress-forget-errors` lets it pass).
    pub forgotten_by_lifecycle: usize,
    pub failed: usize,
    pub skipped: usize,
    pub elapsed_secs: u64,
    pub is_destroy: bool,
    /// The first state write that failed (the run stopped starting new operations then).
    pub state_error: Option<String>,
    /// Objects changed but not saved, for `.oxid/errored-<run_id>.json`.
    pub unsaved: Vec<super::journal::UnsavedObject>,
    /// Objects `import` blocks adopted into state.
    pub imported: usize,
    /// The `check` blocks' results after the apply (those it reached, also when it failed).
    pub checks: Vec<CheckResult>,
}

impl std::fmt::Display for ApplySummary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let action = if self.is_destroy { "Destroy" } else { "Apply" };
        let time = format_elapsed(self.elapsed_secs);
        // An interrupt (Ctrl-C) or lost locks stopped the run, or a resource failed: it did
        // not complete.
        let action = match (crate::state::lock::stop_sent(), self.failed > 0) {
            (true, _) => format!("{action} interrupted."),
            (false, true) => format!("{action} failed."),
            (false, false) => format!("{action} complete!"),
        };
        if self.is_destroy {
            write!(f, "{action} Resources: {} destroyed", self.destroyed)?;
            if self.forgotten > 0 {
                write!(f, ", {} forgotten", self.forgotten)?;
            }
        } else {
            write!(f, "{action} Resources: ")?;
            if self.imported > 0 {
                write!(f, "{} imported, ", self.imported)?;
            }
            write!(
                f,
                "{} added, {} changed, {} destroyed",
                self.added, self.changed, self.destroyed,
            )?;
            if self.forgotten > 0 {
                write!(f, ", {} forgotten", self.forgotten)?;
            }
        }
        if self.failed > 0 {
            write!(f, ", {} failed", self.failed)?;
        }
        write!(f, ". Total time: {}.", time)
    }
}

fn format_elapsed(secs: u64) -> String {
    if secs < 60 {
        format!("{}s", secs)
    } else {
        let mins = secs / 60;
        let remaining = secs % 60;
        if remaining == 0 {
            format!("{}m", mins)
        } else {
            format!("{}m{}s", mins, remaining)
        }
    }
}

/// The resource execution engine orchestrating plan and apply operations.
///
/// This is the core of oxid v2 — it directly communicates with providers
/// via gRPC to plan and apply individual resource changes, using the
/// event-driven DAG walker for maximum parallelism.
pub struct ResourceEngine {
    provider_manager: Arc<ProviderManager>,
    parallelism: usize,
    mask_unchanged: bool,
    /// Where a run leaves its errored file, which a `quarantined` refusal names (`-w`).
    working_dir: String,
    /// The ephemeral resource instances open (design 0008, 3.6).
    ephemerals: Arc<super::ephemeral::EphemeralHandles>,
}

/// Every exit path closes what is still open (a plan that failed, a refusal after it): once,
/// as `shutdown` leaves nothing open.
impl Drop for ResourceEngine {
    fn drop(&mut self) {
        (self.ephemerals).close_all_blocking(&self.provider_manager);
    }
}

impl ResourceEngine {
    pub fn new(provider_manager: Arc<ProviderManager>, parallelism: usize) -> Self {
        let ephemerals: Arc<super::ephemeral::EphemeralHandles> = Arc::default();
        super::ephemeral::close_on_interrupt(
            Arc::clone(&ephemerals),
            Arc::clone(&provider_manager),
        );
        Self {
            provider_manager,
            parallelism,
            mask_unchanged: true,
            working_dir: ".oxid".into(),
            ephemerals,
        }
    }

    /// What the run's evaluations call `provider::…` functions with (see
    /// [`super::provider_functions`]).
    pub fn provider_functions(
        &self,
        workspace: &WorkspaceConfig,
    ) -> Arc<super::provider_functions::ProviderFunctions> {
        let host = Arc::new(super::provider_functions::ProviderFunctions::new(
            Arc::clone(&self.provider_manager),
            workspace,
        ));
        // Graphs built without the run's environment call functions with it too.
        super::provider_functions::install(Arc::clone(&host));
        host
    }

    /// Whether plans work out the masked attributes of unchanged resources (default: yes).
    /// Turn off when only the changes are shown: masking is the costly part of a large plan.
    pub fn mask_unchanged(mut self, yes: bool) -> Self {
        self.mask_unchanged = yes;
        self
    }

    /// The working directory (`-w`), where a run leaves its errored file.
    pub fn working_dir(mut self, dir: &str) -> Self {
        self.working_dir = dir.into();
        self
    }

    /// Get a reference to the provider manager.
    pub fn provider_manager(&self) -> &ProviderManager {
        &self.provider_manager
    }

    /// The nested blocks of every resource and data source type the configuration declares
    /// (with or without instances), from the schemas planning loaded; a type whose schema is
    /// not loaded is left out (its blocks are written as lists).
    async fn block_shapes(&self, workspace: &WorkspaceConfig) -> BlockShapes {
        let provider_map = build_provider_map(workspace);
        let Ok(providers) = resource_graph::ModuleProviders::new(workspace, &provider_map) else {
            return BlockShapes::new();
        };
        let mut out = BlockShapes::new();
        for (path, ws) in config_tree(workspace) {
            let all = (ws.resources.iter().map(|r| (false, r)))
                .chain(ws.data_sources.iter().chain(scoped(ws)).map(|r| (true, r)));
            for (data, r) in all {
                let source = match path.as_str() {
                    "" => resource_graph::resolve_provider_source(r, &provider_map),
                    p => match providers.resolve(p, r) {
                        Ok(s) => s,
                        Err(_) => continue,
                    },
                };
                let fqn = provider_fqn(crate::provider::manager::split_instance(&source).0);
                let key = (data, fqn, r.resource_type.clone());
                if out.contains_key(&key) {
                    continue;
                }
                let pm = &self.provider_manager;
                let schema = match data {
                    true => pm.get_data_source_schema(&source, &r.resource_type).await,
                    false => pm.get_resource_schema(&source, &r.resource_type).await,
                };
                if let Some(block) = schema
                    .ok()
                    .flatten()
                    .as_deref()
                    .and_then(|s| s.get("block"))
                {
                    out.insert(key, BlockShape::of(block));
                }
            }
        }
        out
    }

    /// [`Self::plan_walks`], then the ephemeral instances it opened closed, whatever the plan's
    /// outcome (an error, an interrupt): a close that fails fails the plan.
    pub async fn plan(
        &self,
        workspace: &WorkspaceConfig,
        backend: &dyn StateBackend,
        workspace_id: &str,
        opts: &PlanOptions,
    ) -> Result<PlanSummary> {
        let planned = self
            .plan_walks(workspace, backend, workspace_id, opts)
            .await;
        let closed = self.ephemerals.close_walk(&self.provider_manager).await;
        // An apply in this process opens what provider configurations read again.
        self.ephemerals.set_planned();
        let summary = planned?;
        match closed {
            Some((_, e)) => Err(e),
            None => Ok(summary),
        }
    }

    /// Plan all resources in the workspace, as `opts` says.
    /// With `opts.refresh`, reads each resource from the cloud provider (detects drift, slower);
    /// without, uses cached state from the database (fast).
    /// With `opts.targets`, only plans those resources and their transitive dependencies.
    ///
    /// Nodes are planned through the DAG walker (`parallelism` at a time); a node starts once
    /// its dependencies' planned states are in the shared map. Changes are returned in
    /// topological order whatever the parallelism, and any node failure fails the plan.
    #[tracing::instrument(
        name = "Plan phase",
        target = "run_span",
        level = "info",
        skip_all,
        fields(
            oxid.plan.mode = if opts.destroy { "destroy" } else { "normal" },
            oxid.plan.refresh = opts.refresh,
        )
    )]
    async fn plan_walks(
        &self,
        workspace: &WorkspaceConfig,
        backend: &dyn StateBackend,
        workspace_id: &str,
        opts: &PlanOptions,
    ) -> Result<PlanSummary> {
        let (refresh, targets, destroy) = (opts.refresh, opts.targets.as_slice(), opts.destroy);
        let excludes = opts.excludes.as_slice();
        super::builtin_provider::set_config_root(std::path::Path::new(&workspace.root_dir));
        let provider_map = build_provider_map(workspace);
        let var_defaults = build_variable_defaults(workspace)?;
        super::journal::scan_for(workspace, &var_defaults);

        // Start and configure all providers (verifying their packages) while state loads.
        let filter = crate::state::models::ResourceFilter::default();
        let (initialized, rows, stored_outputs) = tokio::join!(
            self.initialize_providers(workspace),
            backend.list_resources(workspace_id, &filter),
            backend.list_outputs(workspace_id, Some("")),
        );
        initialized?;
        let mut rows = rows?;

        // The schemas' types and sensitive attributes, which mark the states (design 0003).
        let types = self.state_types_of(workspace, &provider_map).await;
        let mut env =
            super::functions::FnEnv::new(super::functions::Phase::Plan, chrono::Utc::now());
        // The files functions read, for a saved plan to check at apply.
        env.reads = Some(Arc::default());
        env.functions = Some(self.provider_functions(workspace));
        // shortcut: printed with the deprecation warnings, so `-deprecation=module:none` hides
        // them too; give PlanSummary its own warnings if that matters.
        for (summary, detail) in resource_graph::provider_for_each_warnings(workspace) {
            env.note_deprecation(super::functions::Deprecation {
                summary,
                detail,
                local: true,
            });
        }
        // Parsed once: the data sources read to expand and the prior states take them.
        let mut stored: HashMap<String, StoredInstance> = rows
            .iter()
            .map(|r| Ok((r.address.clone(), StoredInstance::from_row(r)?)))
            .collect::<Result<_>>()?;
        let secrets = stored_secrets(&stored);
        let root_scope = || {
            EvalScope::from_workspace(workspace)
                .with_secrets(secrets.clone())
                .with_types(types.clone())
                .with_fn_env(env.clone())
        };
        // Prior states, then planned ones; the data sources read to expand come first.
        let resource_states = Arc::new(DashMap::new());
        // A sensitive `for_each` is refused (from its value) before it is expanded, so its
        // keys never show.
        let Expanded {
            built,
            pre_planned: mut pre_read,
            values: mut expansion_values,
            moved_from,
        } = self
            .expanded_graph(
                workspace,
                &provider_map,
                &var_defaults,
                &rows,
                &stored,
                &resource_states,
                &root_scope,
                opts,
            )
            .await?;
        let resource_graph::BuiltGraph {
            graph,
            nodes: node_map,
            scopes: built_scopes,
            imports,
            ..
        } = built;
        self.refuse_missing_provider_instances(&graph).await?;
        // A refresh-only plan imports nothing, as it plans nothing.
        let imports = match opts.refresh_only {
            true => HashMap::new(),
            false => plan_imports(
                workspace,
                &imports,
                root_scope(),
                &var_defaults,
                &resource_states,
            )?,
        };

        // Target filter: the targets plus their transitive dependencies, or for destroy their
        // transitive dependents (what `destroy -target` removes, see `destroy_addresses`).
        // `-exclude` the other way: everything but the excluded and what depends on them, or
        // for destroy what they depend on (those stay too).
        let target_indices: Option<std::collections::HashSet<petgraph::graph::NodeIndex>> =
            if !excludes.is_empty() {
                let direction = match destroy {
                    true => petgraph::Direction::Incoming,
                    false => petgraph::Direction::Outgoing,
                };
                let excluded = targeted_nodes(&graph, excludes, direction);
                Some(
                    (graph.node_indices())
                        .filter(|i| !excluded.contains(i))
                        .collect(),
                )
            } else if targets.is_empty() {
                None // No filter — plan everything
            } else {
                let direction = match destroy {
                    true => petgraph::Direction::Outgoing,
                    false => petgraph::Direction::Incoming,
                };
                let included = targeted_nodes(&graph, targets, direction);
                if included.is_empty() {
                    println!(
                        "{}",
                        "Warning: no resources matched the given -target addresses."
                            .yellow()
                            .bold()
                    );
                }
                Some(included)
            };

        // Pre-load existing resource states once: prior states for planning, and the shared
        // map so cross-resource references resolve.
        let mut prior_states = HashMap::new();
        // `moved` blocks first, then Terraform's implied moves fill the gaps (`x` <-> `x[0]`
        // when `count` was added or removed): planned at the new address. A destroy deletes
        // the stored objects wherever they are.
        let (mut moves, moved_objects) = match destroy {
            false => {
                let pm = &self.provider_manager;
                explicit_moves(pm, workspace, &graph, &node_map, &mut rows, false).await?
            }
            true => Default::default(),
        };
        for (to, from) in implied_moves(&graph, &mut rows) {
            let original = moves.remove(&from).unwrap_or(from);
            moves.insert(to, original);
        }
        if !destroy && !targets.is_empty() {
            refuse_untargeted_moves(&moves, targets)?;
        }
        // A quarantined `import` target is refused (as its apply is) before its import read,
        // whose own error (an id that does not exist) would hide the refusal. After the moves:
        // a target with a row (moved there or not) is not read.
        let reading: Vec<&str> = (imports.keys())
            .filter(|a| !destroy && !rows.iter().any(|r| &r.address == *a))
            .filter(|a| {
                target_indices
                    .as_ref()
                    .is_none_or(|t| node_map.get(a.as_str()).is_some_and(|i| t.contains(i)))
            })
            .map(String::as_str)
            .collect();
        if !reading.is_empty() {
            let pending = (backend
                .list_pending_ops(workspace_id, crate::state::lock::process_holder()))
            .await?;
            crate::recovery::quarantine::refuse(
                backend,
                &self.working_dir,
                workspace_id,
                &pending,
                &reading,
            )
            .await?;
        }
        // A resource planned to expand from another prior object than the whole graph's
        // moves give it (design 0005) is planned again, with what depends on it; checked
        // below.
        let mut again = HashSet::new();
        // So is one an `import` block names, which those rounds did not know.
        for (address, c) in &pre_read {
            let from = moves.get(address);
            let import = imports.contains_key(address);
            if c.action != ResourceAction::Read && (from != moved_from.get(address) || import) {
                if let Some(&i) = node_map.get(address) {
                    collect_reachable(&graph, i, petgraph::Direction::Outgoing, &mut again);
                }
            }
        }
        let replanned: HashMap<String, PlannedChange> = (again.iter())
            .filter_map(|&i| pre_read.remove_entry(graph[i].address()))
            .collect();
        // A destroy plan refreshes what destroy removes, as destroy does: objects gone outside
        // oxid drop out, the rest are planned from their current state.
        let mut refreshed = Refreshed::new();
        // `removed` blocks without `destroy = true`: forgotten, never destroyed, a destroy too.
        let forget = forgotten_rows(workspace, &graph, &rows)?;
        let to_destroy = match destroy {
            true => destroy_addresses_in(&graph, targets, excludes, &managed_addresses(&rows))
                .into_iter()
                .filter(|a| !forget.contains_key(a))
                .collect(),
            false => Vec::new(),
        };
        if destroy && refresh {
            refreshed = self
                .refresh_rows(&graph, &node_map, workspace, &rows, &to_destroy, true)
                .await?;
            rows.retain(|r| refreshed.get(&r.address).is_none_or(|c| !c.state.is_null()));
        }
        for res in &rows {
            // Parsed above at the address it was stored at, unless moved to another type.
            let at = moves.get(&res.address).unwrap_or(&res.address);
            let parsed = match moved_objects.contains_key(&res.address) {
                true => None,
                false => stored.remove(at),
            };
            let current = match (refreshed.remove(&res.address), parsed) {
                (Some(current), _) => current,
                (None, Some(s)) => s,
                (None, None) => StoredInstance::from_row(res)?,
            };
            prior_states.insert(res.address.clone(), current);
        }
        let scopes = Arc::new(NodeScopes::new(
            root_scope().with_graph(&graph),
            &built_scopes,
        ));
        for (address, stored) in &prior_states {
            // A data source read to expand keeps the value read.
            if pre_read.contains_key(address) {
                continue;
            }
            let state = scopes
                .root()
                .state_value(address, &stored.state, &stored.sensitive_attrs);
            resource_states.insert(address.clone(), state);
        }
        // As destroy refuses: those gone outside oxid are only forgotten.
        let in_state = managed_addresses(&rows);
        let to_destroy_set: std::collections::HashSet<String> = to_destroy
            .into_iter()
            .filter(|a| in_state.contains(a))
            .collect();
        check_destroy_prevent_destroy(&graph, &to_destroy_set)?;
        // In state but no longer configured: planned for deletion, by their stored provider.
        // Those `-exclude` names stay as they are.
        // A refresh-only plan only refreshes them (below), as orphans.
        let (mut forgets, orphans): (Vec<_>, Vec<_>) = orphan_rows(&graph, &rows, targets)
            .into_iter()
            .filter(|r| !excludes.iter().any(|e| target_selects(e, &r.address)))
            .partition(|r| forget.contains_key(&r.address) && !opts.refresh_only);
        // A destroy forgets the configured ones too (`lifecycle { destroy = false }`).
        let forgotten_configured: HashSet<String> = match destroy {
            true => destroy_addresses_in(&graph, targets, excludes, &in_state)
                .into_iter()
                .filter(|a| forget.contains_key(a) && forgets.iter().all(|r| &r.address != a))
                .collect(),
            false => HashSet::new(),
        };
        forgets.extend(
            rows.iter()
                .filter(|r| forgotten_configured.contains(&r.address)),
        );
        // A refresh-only plan deletes nothing: its orphans are refreshed.
        let mut orphans_refreshed = Refreshed::new();
        if opts.refresh_only {
            let at: Vec<String> = orphans.iter().map(|r| r.address.clone()).collect();
            orphans_refreshed = self
                .refresh_rows(&graph, &node_map, workspace, &rows, &at, false)
                .await?;
        } else {
            if !destroy {
                refuse_collapsed_rows(backend, workspace_id, workspace, &orphans, targets).await?;
                refuse_imported_numeric_keys(backend, workspace_id, &graph, &orphans, targets)
                    .await?;
            }
            check_orphans_prevent_destroy(workspace, &orphans)?;
            let orphan_graph = orphan_graph(&orphans, &provider_map);
            self.start_orphan_providers(workspace, &orphan_graph)
                .await?;
        }

        // Fail on cycles or bad references in locals before planning anything
        validate_locals(
            &EvalContext::with_states(var_defaults.clone(), Arc::clone(&resource_states))
                .with_scope(Arc::clone(scopes.root())),
        )?;

        let planner = Arc::new(NodePlanner {
            pm: Arc::clone(&self.provider_manager),
            var_defaults: var_defaults.clone(),
            scopes: Arc::clone(&scopes),
            resource_states,
            pre_read,
            prior_states,
            refresh,
            destroy,
            refresh_only: opts.refresh_only,
            replace: opts.replace.iter().cloned().collect(),
            imports,
            forgotten: forgotten_configured,
            targets: target_indices.clone(),
            data_deps: data_deps(&graph),
            nodes: node_map.clone(),
            bases: bases_of(&graph),
            changes: Default::default(),
            errors: Default::default(),
            checks: Default::default(),
            ephemerals: Arc::clone(&self.ephemerals),
        });
        let order = self.walk_planner(&graph, &planner).await?;
        // In the configuration's order (the walk's is timing's).
        let mut checks = std::mem::take(&mut *lock(&planner.checks));
        checks.sort_by_key(|c| node_map.get(&c.address).copied());
        let mut planned = std::mem::take(&mut *lock(&planner.changes));
        // A data source read to expand a `count` / `for_each` is in the plan even outside the
        // targets (the walk did not visit it): apply expands the graph from it.
        for (address, change) in &planner.pre_read {
            if let Some(&idx) = node_map.get(address) {
                if change.action == ResourceAction::Read {
                    planned.entry(idx).or_insert_with(|| change.clone());
                }
            }
        }
        // Apply expands from what is planned for a resource planned again (checked below).
        for c in expansion_values.iter_mut() {
            if let Some(now) = (replanned.get(&c.address))
                .and(node_map.get(&c.address))
                .and_then(|i| planned.get(i))
            {
                *c = now.clone();
            }
        }
        // Those the walk reached (a destroy plan opens none).
        let ephemerals: Vec<PlannedEphemeral> = (order.iter())
            .filter(|i| !destroy && target_indices.as_ref().is_none_or(|t| t.contains(i)))
            .filter_map(|&i| match &graph[i] {
                DagNode::Ephemeral {
                    address,
                    provider_source,
                    index,
                    ..
                } => Some(PlannedEphemeral {
                    address: address.clone(),
                    provider_source: provider_source.clone(),
                    index: resource_index_to_json(index.as_ref()),
                }),
                _ => None,
            })
            .collect();
        let mut changes = Vec::new();
        let mut outputs = Vec::new();
        let secrets = sensitive_values(workspace, &var_defaults);
        for idx in order {
            if let Some(change) = planned.remove(&idx) {
                changes.push(change);
            }
            // Under -target an output is planned only when it has dependencies and all of them
            // are in the target set (targets plus what they depend on). Stricter than OpenTofu,
            // which plans it when any is and so can save a wrong value (`tostring(null)` for
            // an untargeted dependency not yet in state); oxid leaves the output as it was.
            if let DagNode::Output { ref name, .. } = graph[idx] {
                // Destroy removes every output (below).
                if destroy {
                    continue;
                }
                if let Some(ref targets) = target_indices {
                    let mut deps = graph
                        .neighbors_directed(idx, petgraph::Direction::Incoming)
                        .peekable();
                    // `-exclude` leaves out only those reading what it excludes.
                    let none = deps.peek().is_none() && excludes.is_empty();
                    if none || !deps.all(|dep| targets.contains(&dep)) {
                        continue;
                    }
                }
                // Evaluate now so a broken output fails the plan, not the apply.
                let (mut value, mut value_type, mut sensitive) = (None, None, false);
                if let Some(out) = workspace.outputs.iter().find(|o| &o.name == name) {
                    sensitive = out.sensitive;
                    let ctx = EvalContext::with_states(
                        var_defaults.clone(),
                        Arc::clone(&planner.resource_states),
                    )
                    .with_scope(Arc::clone(planner.scopes.root()));
                    // Preconditions first, as in OpenTofu: they guard the value.
                    check_output_preconditions(out, &ctx, false)?;
                    let typed = super::eval::eval(&out.value, &ctx)
                        .with_context(|| format!("in output \"{name}\""))?;
                    refuse_sensitive_output(out, &typed)?;
                    let v = super::eval::to_json(&typed)
                        .with_context(|| format!("in output \"{name}\""))?;
                    // Partly known values are kept: plan shows and plan JSON writes their
                    // known parts.
                    value = Some(v).filter(|v| !super::unknown::is_unknown(v));
                    value_type = typed.is_wholly_known().then(|| typed.ty().to_json());
                }
                outputs.push(PlannedOutput {
                    name: name.clone(),
                    action: ResourceAction::Create,
                    value_known: value.as_ref().is_some_and(|v| !contains_unknown(v)),
                    value,
                    value_type,
                    sensitive,
                    prior: None,
                });
            }
        }

        // Forgotten: shown as stored, no provider involved (its provider may be gone).
        // Why each is deleted, as OpenTofu tells it (a destroy gives none).
        let reason = |address: &str| {
            (!destroy).then(|| delete_reason(workspace, &built_scopes, address).to_string())
        };
        for row in &forgets {
            let stored = &planner.prior_states[&row.address];
            let mut change = orphan_change(row, stored, stored.state.clone());
            change.action = ResourceAction::Forget;
            change.action_reason = match forget.get(&row.address) {
                Some(Some(why)) => Some(why.to_string()),
                _ => reason(&row.address),
            };
            change.provider_source = stored_provider_instance(row, &provider_map);
            eprintln!(
                "\n{} Resource going to be removed from the state: After this plan gets applied, the resource {} will not be managed anymore by oxid. In case you want to manage the resource again, you will have to import it.",
                "Warning:".yellow().bold(),
                row.address
            );
            crate::output::json_ui::warn_later(
                "Resource going to be removed from the state",
                &format!(
                    "After this plan gets applied, the resource {} will not be managed anymore by oxid.\n\nIn case you want to manage the resource again, you will have to import it.",
                    row.address
                ),
            );
            changes.push(change);
        }
        for row in &orphans {
            let stored = &planner.prior_states[&row.address];
            let source = stored_provider_instance(row, &provider_map);
            let pm = &self.provider_manager;
            let schema = pm
                .get_resource_schema(&source, &row.resource_type)
                .await
                .ok()
                .flatten();
            let (state, _) =
                upgrade_stored(pm, &source, &row.resource_type, stored, schema.as_deref())
                    .await
                    .with_context(|| format!("{}: upgrading state failed", row.address))?;
            let state = match schema {
                Some(ref s) => build_full_resource_config(&state, s),
                None => state,
            };
            let mut change = orphan_change(row, stored, state);
            change.provider_source = source;
            change.action_reason = reason(&row.address);
            if let Some(current) = orphans_refreshed.remove(&row.address) {
                let state = Some(current.state).filter(|s| !s.is_null());
                mark_refreshed(&mut change, state, current.private);
            }
            changes.push(change);
        }

        // Per address: blocks counted whole by the schema, and the paths of their sensitive parts.
        let mut nested_parts = HashMap::new();
        let mut schemas = HashMap::new();
        for change in &mut changes {
            change.moved_from = moves.get(&change.address).cloned();
            change.moved_object = moved_objects.get(&change.address).cloned();
            // Moved to an address the configuration does not have.
            if change.moved_from.is_some()
                && change.action_reason.as_deref() == Some("delete_because_no_resource_config")
            {
                change.action_reason = Some("delete_because_no_move_target".into());
            }
            let schema = if is_data_address(&change.address) {
                self.provider_manager
                    .get_data_source_schema(&change.provider_source, &change.resource_type)
                    .await
            } else {
                self.provider_manager
                    .get_resource_schema(&change.provider_source, &change.resource_type)
                    .await
            };
            let schema = schema.ok().flatten();
            change.schema_version = schema.as_deref().and_then(schema_version_of);
            change.schema_sensitive = schema
                .as_deref()
                .map(schema_sensitive_keys)
                .unwrap_or_default();
            let block = schema.as_deref().and_then(|s| s.get("block"));
            change.blocks = block.map(BlockShape::of).unwrap_or_default();
            if let Some(block) = block.filter(|_| !is_data_address(&change.address)) {
                change.write_only = super::objchange::write_only_names(block);
                // A plan never holds the configuration's write-only values, as in OpenTofu.
                if let Some(config) = change.user_config.as_mut() {
                    super::objchange::take_write_only(block, config);
                }
            }
            if let Some(schema) = schema.as_deref() {
                let states = [
                    &change.user_config,
                    &change.planned_state,
                    &change.prior_state,
                ];
                let parts = schema_sensitive_parts(schema, &states);
                if !parts.0.is_empty() {
                    nested_parts.insert(change.address.clone(), parts);
                }
            }
            schemas.insert(change.address.clone(), schema);
        }
        // Sensitive variables' values are masked wherever they show in resource attributes (a
        // display safety net: it never marks an output, plans an update or saves a mark).
        // Values of schema-sensitive attributes are not: such an attribute can hold a plain
        // value copied in (an SSM parameter's value), and marks never flow back to its source.
        let hidden = Secrets::new(&secrets)?;
        let stored_providers: HashMap<&str, &crate::state::models::ResourceState> =
            rows.iter().map(|r| (r.address.as_str(), r)).collect();
        for change in &mut changes {
            let stored = planner.prior_states.get(&change.address);
            // The marks apply saves: from the configuration and schemas (orphans have none).
            let instance = node_map.get(&change.address).map(|&i| {
                let key = match graph[i].index() {
                    Some(crate::config::types::ResourceIndex::ForEach(k, _)) => Some(k.as_str()),
                    _ => None,
                };
                (graph[i].base_address(), key)
            });
            // Marks into a set cover the set: its elements have no stable position.
            let schema = schemas.get(&change.address).and_then(|s| s.as_deref());
            let set_safe = |marks: &[String]| {
                let attributes = change
                    .planned_state
                    .as_ref()
                    .or(change.prior_state.as_ref());
                crate::state::models::set_safe_marks(marks, schema, attributes)
            };
            // From `plan_node`: the marks the planned value carries besides the schema's
            // (its configuration's, and those of values `ignore_changes` keeps).
            let own = std::mem::take(&mut change.new_sensitive);
            change.new_sensitive = match instance {
                Some(_) => set_safe(&[change.schema_sensitive.clone(), own.clone()].concat()),
                None => Vec::new(),
            };
            // An unchanged resource whose marks differ from its stored ones is updated in
            // place to save them, as in OpenTofu. Schema marks are left out: apply always
            // saves them, and rows imported without them (or with a block's sensitive
            // attributes each by its path, as OpenTofu and `state export` write them) must not
            // plan updates.
            let parts = nested_parts.get(&change.address).map(|(_, p)| p);
            // Compared as they mark the object: a mark written by an earlier version
            // (`ingress["k"]` of a block now a list) and the whole attribute it stands for
            // are the same.
            let object = change
                .planned_state
                .as_ref()
                .or(change.prior_state.as_ref());
            let extra = |marks: &[String]| -> std::collections::HashSet<String> {
                marked_parts(planner.scopes.root(), &change.address, object, marks)
                    .iter()
                    .filter(|k| !change.schema_sensitive.contains(k))
                    .filter(|k| !parts.is_some_and(|p| p.contains(k)))
                    .cloned()
                    .collect()
            };
            // A refresh-only plan changes nothing, marks neither.
            let unchanged = change.action == ResourceAction::NoOp && !opts.refresh_only;
            // A changed row is written with its stored provider: recorded after it too.
            let rewritten = matches!(
                change.action,
                ResourceAction::Update | ResourceAction::Replace
            );
            if let Some(row) = stored_providers
                .get(change.address.as_str())
                .filter(|_| unchanged || rewritten)
            {
                change.save_provider =
                    self.moved_provider(row, &change.provider_source, &provider_map);
            }
            if let Some(s) = stored.filter(|_| unchanged) {
                let (old, new) = (extra(&s.sensitive_attrs), extra(&change.new_sensitive));
                if old != new {
                    // Marks made precise or added (rows written by an earlier version) are
                    // saved quietly; an attribute no longer marked at all is a visible update.
                    match marks_only_precise(&old, &new) {
                        true => change.resave_marks = change.new_sensitive.clone(),
                        false => change.action = ResourceAction::Update,
                    }
                }
                change.missing_marks = (change.schema_sensitive.iter())
                    .filter(|k| !s.sensitive_attrs.contains(k))
                    .cloned()
                    .collect();
            }
            // Unchanged resources are only shown (so masked) in plan files and JSON plans.
            if change.action == ResourceAction::NoOp
                && change.moved_from.is_none()
                && change.importing.is_none()
                && !change.refreshed
                && !self.mask_unchanged
            {
                continue;
            }
            // Shown masked: the new marks, the stored ones, and values showing a secret.
            let states = [
                &change.user_config,
                &change.planned_state,
                &change.prior_state,
            ];
            let mut keys = sensitive_attrs(&change.new_sensitive, &states, &hidden);
            keys.extend(stored.into_iter().flat_map(|s| s.sensitive_attrs.clone()));
            // The schema's marks too: a removed resource has no new marks, and a row imported
            // from Terraform 1.5 state stored none.
            keys.extend(change.schema_sensitive.iter().cloned());
            // A block the schema counts whole for a sensitive part shows with only its
            // sensitive parts masked, as in Terraform, plus what the configuration marks in it.
            if let Some((whole, paths)) = nested_parts.get(&change.address) {
                let config = instance.map(|_| own.clone()).unwrap_or_default();
                // A removed resource has no configuration to tell what it marked inside the
                // block (stored marks hold it whole): it stays masked whole.
                if instance.is_some() {
                    keys.retain(|k| !whole.contains(k));
                }
                keys.extend(paths.iter().cloned());
                keys.extend(config);
            }
            change.sensitive_attrs = set_safe(&keys);
        }
        // An output is sensitive only as declared: referencing a marked value without
        // `sensitive = true` failed above, and an equal value elsewhere is no reference.
        // Against the stored outputs: unchanged ones are no-ops, unconfigured ones removed.
        let mut stored: std::collections::BTreeMap<String, _> = stored_outputs?
            .into_iter()
            .map(|o| (o.output_name.clone(), o))
            .collect();
        for o in &mut outputs {
            let prior = stored.remove(&o.name);
            // A null output is no output, as OpenTofu stores none: null to a value adds it,
            // a value to null removes it.
            let value = prior
                .as_ref()
                .and_then(|p| serde_json::from_str::<serde_json::Value>(&p.output_value).ok())
                .filter(|v| !v.is_null());
            let was_sensitive = prior.as_ref().is_some_and(|p| p.sensitive);
            // A stored sensitive output stays sensitive (masked, and encrypted on PostgreSQL)
            // even when no longer declared so: making it plain is not decided by a plan. To
            // store it plain, remove the output, apply, and add it back.
            o.sensitive |= was_sensitive;
            // A deprecated null output is new, not a no-op: no stored output is deprecated.
            let deprecated =
                (workspace.outputs.iter()).any(|c| c.name == o.name && c.deprecated.is_some());
            o.action = match (&value, o.value.as_ref().is_some_and(|v| v.is_null())) {
                (None, true) if !deprecated => ResourceAction::NoOp,
                (None, _) => ResourceAction::Create,
                (Some(_), true) => ResourceAction::Delete,
                (v, false) if v == &o.value && was_sensitive == o.sensitive => ResourceAction::NoOp,
                _ => ResourceAction::Update,
            };
            o.prior = value;
        }
        for (name, prior) in stored {
            if destroy || !workspace.outputs.iter().any(|o| o.name == name) {
                let value: Option<serde_json::Value> = serde_json::from_str(&prior.output_value)
                    .ok()
                    .filter(|v: &serde_json::Value| !v.is_null());
                // A null output is no output (apply still drops its row).
                if value.is_none() && !prior.sensitive {
                    continue;
                }
                outputs.push(PlannedOutput {
                    name,
                    action: ResourceAction::Delete,
                    value_known: true,
                    value: None,
                    value_type: None,
                    sensitive: prior.sensitive,
                    prior: value,
                });
            }
        }

        // Log each planned change
        for change in &changes {
            if change.action != ResourceAction::NoOp {
                info!(
                    event = "resource.plan",
                    address = %change.address,
                    resource_type = %change.resource_type,
                    action = %change.action,
                    provider = %change.provider_source,
                    requires_replace = ?change.requires_replace,
                    "Resource planned"
                );
            }
        }

        let count = |action: ResourceAction| changes.iter().filter(|c| c.action == action).count();
        let creates = count(ResourceAction::Create);
        let updates = count(ResourceAction::Update);
        let deletes = count(ResourceAction::Delete);
        let replaces = count(ResourceAction::Replace);
        let no_ops = count(ResourceAction::NoOp);
        let forgets = count(ResourceAction::Forget);
        let imports = changes.iter().filter(|c| c.importing.is_some()).count();
        let check_reads = (changes.iter())
            .filter(|c| c.action_reason.as_deref() == Some(READ_BECAUSE_CHECK_NESTED))
            .filter(|_| !opts.refresh_only)
            .count();
        warn_possible_moves(&changes);

        // Build variables map from workspace config (resolved defaults). An ephemeral variable's
        // given value is never in a plan; its default is, as `tofu show -json` writes it.
        let mut variables = std::collections::HashMap::new();
        for var in workspace
            .variables
            .iter()
            .filter(|v| !(v.ephemeral && v.from_input))
        {
            // A value given (`.tfvars`, `-var`, `TF_VAR_*`) as it was given, not converted to
            // the variable's type: OpenTofu's plan keeps the raw input values.
            let given = (var.default.as_ref())
                .filter(|_| var.from_input)
                .and_then(|e| eval_expression(e, &EvalContext::plan_only(HashMap::new())).ok());
            let value = match (given, var_defaults.get(&var.name)) {
                (Some(v), _) => v,
                (None, Some(v)) => super::eval::to_json(v)?,
                (None, None) => serde_json::Value::Null,
            };
            variables.insert(var.name.clone(), serde_json::json!({"value": value}));
        }

        let shapes = self.block_shapes(workspace).await;
        let configuration = build_plan_configuration(workspace, &var_defaults, &shapes);

        info!(
            event = "plan.summary",
            creates = creates,
            updates = updates,
            deletes = deletes,
            replaces = replaces,
            no_ops = no_ops,
            total_resources = changes.len(),
            "Plan complete"
        );

        // Deposed objects are destroyed by a whole plan (not `-target`, `-exclude` or
        // `-refresh-only`), as OpenTofu plans them.
        let deposed = match targets.is_empty() && excludes.is_empty() && !opts.refresh_only {
            true => deposed_changes(backend, workspace_id).await?,
            false => Vec::new(),
        };
        for d in &deposed {
            let key = d
                .deposed
                .as_ref()
                .map(|d| d.key.as_str())
                .unwrap_or_default();
            let what = format!("{} (deposed object {key})", d.address);
            self.refuse_missing_instance(&what, &d.provider_source)
                .await?;
        }
        let summary = PlanSummary {
            deposed,
            ephemerals,
            changes,
            outputs,
            creates,
            updates,
            deletes,
            replaces,
            no_ops,
            forgets,
            variables,
            configuration,
            plan_timestamp: env.plan_timestamp,
            targeted: !targets.is_empty() || !excludes.is_empty(),
            files_read: env
                .reads
                .as_ref()
                .map(|r| lock(r).clone())
                .unwrap_or_default(),
            expansion_values,
            imports,
            check_reads,
            refresh_only: opts.refresh_only,
            checks,
            // shortcut: `Warning` does not say whether the module call's source is local, so
            // `-deprecation=module:local` keeps them all; add the flag when main filters on it.
            deprecations: (env.deprecations().into_iter())
                .map(|d| Warning {
                    summary: d.summary,
                    detail: d.detail,
                })
                .collect(),
        };
        // A resource planned again from the row a move brought it must expand as before,
        // or apply (which expands from that plan) would not expand what this plan holds.
        if !replanned.is_empty() {
            let again = plan_graph(
                workspace,
                &provider_map,
                &var_defaults,
                &summary,
                &root_scope(),
            )?;
            // The same instances, with the same `each.value` (a key compares by key only).
            let same = |a: &String, &j: &NodeIndex| {
                node_map
                    .get(a)
                    .is_some_and(|&i| match (graph[i].index(), again.graph[j].index()) {
                        (
                            Some(ResourceIndex::ForEach(_, v)),
                            Some(ResourceIndex::ForEach(_, w)),
                        ) => v == w,
                        (x, y) => x == y,
                    })
            };
            if again.nodes.len() != node_map.len() || again.nodes.iter().any(|(a, j)| !same(a, j)) {
                let mut moved: Vec<&String> = replanned.keys().collect();
                moved.sort();
                anyhow::bail!(
                    "a `count` or `for_each` expands otherwise once {} is planned from the \
                     object a `moved` block brings it; move it first (`oxid state mv`), then \
                     plan again",
                    moved
                        .iter()
                        .map(|a| a.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                );
            }
        }
        refuse_unsupported(&summary, &graph, workspace)?;
        Ok(summary)
    }

    /// Plan the nodes of `graph` through the DAG walker (`parallelism` at a time; under
    /// `-target` only the planner's targets). Returns the topological order, or the first
    /// failure in it, so the error reported does not depend on timing.
    async fn walk_planner(
        &self,
        graph: &resource_graph::ResourceGraph,
        planner: &Arc<NodePlanner>,
    ) -> Result<Vec<NodeIndex>> {
        let walker_planner = Arc::clone(planner);
        let executor: NodeExecutor = Box::new(move |idx: NodeIndex, node: DagNode| {
            let planner = Arc::clone(&walker_planner);
            Box::pin(async move { planner.run(idx, node).await })
        });
        // Under -target only the target set is walked: what lies outside plans nothing, and
        // the set holds what its nodes depend on (destroy: what plans before them is unused).
        let mut walker = DagWalker::new(self.parallelism);
        if let Some(ref t) = planner.targets {
            walker = walker.only(t.clone());
        }
        let results = walker
            .walk(
                graph,
                Arc::new(executor),
                crate::dag::walker::WalkMode::Plan,
            )
            .await?;

        let order = resource_graph::topological_order(graph)?;
        let mut errors = std::mem::take(&mut *lock(&planner.errors));
        // Failures that never reached the planner (a panicking node)
        for r in results {
            if let NodeStatus::Failed(msg) = r.status {
                errors
                    .entry(r.node_index)
                    .or_insert_with(|| anyhow::anyhow!("{}: {}", r.address, msg));
            }
        }
        if !errors.is_empty() {
            // Report the first failure in dependency order, so the error is deterministic.
            let first = order
                .iter()
                .position(|i| errors.contains_key(i))
                .map(|p| order[p])
                .context("plan failed")?;
            let err = errors.remove(&first).context("plan failed")?;
            if errors.is_empty() {
                return Err(err);
            }
            return Err(err.context(format!(
                "plan failed ({} more resource(s) failed too)",
                errors.len()
            )));
        }
        Ok(order)
    }

    /// The graph of `workspace` to plan (design 0002, 4.3; design 0005). For a destroy, a
    /// `count` or `for_each` waiting for resources takes the instances the stored `rows` hold.
    /// Otherwise the data sources and managed resources such expansions wait for are read and
    /// planned first (with what they read) and the graph is built again from their values,
    /// until none waits; one still waiting fails with its error. Never a graph with
    /// expansions waiting: its rows below a call not expanded would look like orphans.
    /// Returns the graph and what was read and planned on the way (see [`Expanded`]).
    #[allow(clippy::too_many_arguments)]
    async fn expanded_graph(
        &self,
        workspace: &WorkspaceConfig,
        provider_map: &HashMap<String, String>,
        var_defaults: &HashMap<String, Value>,
        rows: &[crate::state::models::ResourceState],
        stored: &HashMap<String, StoredInstance>,
        states: &Arc<DashMap<String, Value>>,
        root_scope: &dyn Fn() -> EvalScope,
        opts: &PlanOptions,
    ) -> Result<Expanded> {
        use resource_graph::Expansion;
        if opts.destroy {
            let addresses: Vec<String> = rows.iter().map(|r| r.address.clone()).collect();
            let built = resource_graph::build_graph(
                workspace,
                provider_map,
                var_defaults,
                Expansion::State(&addresses),
                true,
            )?;
            return Ok(Expanded {
                built,
                pre_planned: HashMap::new(),
                values: Vec::new(),
                moved_from: HashMap::new(),
            });
        }
        let mut values: HashMap<String, Value> = HashMap::new();
        let mut read: HashMap<String, PlannedChange> = HashMap::new();
        let mut used = Vec::new();
        let mut moved_from = HashMap::new();
        let env = root_scope().fn_env;
        loop {
            let built = resource_graph::build_graph_in(
                workspace,
                provider_map,
                var_defaults,
                Expansion::Data(&values),
                false,
                env.clone(),
            )?;
            let Some(first) = built.pending.first() else {
                return Ok(Expanded {
                    built,
                    pre_planned: read,
                    values: used,
                    moved_from,
                });
            };
            let error = pending_error(first);
            let graph = &built.graph;
            // Every instance of each resource waited for, and what it reads.
            let waited: HashSet<&str> = (built.pending.iter())
                .flat_map(|p| &p.waits_for)
                .filter_map(|a| built.nodes.get(a))
                .map(|&i| graph[i].base_address())
                .collect();
            let mut wanted = HashSet::new();
            for i in graph.node_indices() {
                if !matches!(graph[i], DagNode::Output { .. })
                    && waited.contains(graph[i].base_address())
                {
                    collect_reachable(graph, i, petgraph::Direction::Incoming, &mut wanted);
                }
            }
            // What reads an expansion still waiting (it has no instances yet), and what
            // depends on that, is planned in a later round, once it has expanded.
            let mut later = HashSet::new();
            for &i in &built.blocked {
                collect_reachable(graph, i, petgraph::Direction::Outgoing, &mut later);
            }
            wanted.retain(|i| !later.contains(i));
            // A resource waited for gives values only when every instance is planned now.
            let ready: HashSet<&str> = (waited.iter().copied())
                .filter(|&b| {
                    (graph.node_indices())
                        .filter(|&i| graph[i].base_address() == b)
                        .all(|i| wanted.contains(&i))
                })
                .collect();
            if ready.is_empty() {
                return Err(error);
            }
            // Prior objects where plan will find them: moved as far as this graph shows
            // (plan moves them again from the whole graph and plans again what differs).
            let mut moved_rows = rows.to_vec();
            let pm = &self.provider_manager;
            // An object moved to another type is planned from the moved row, as plan does.
            let (mut moves, other_type) =
                (explicit_moves(pm, workspace, graph, &built.nodes, &mut moved_rows, true))
                    .await
                    .unwrap_or_else(|_| {
                        moved_rows = rows.to_vec();
                        Default::default()
                    });
            for (to, from) in implied_moves(graph, &mut moved_rows) {
                let original = moves.remove(&from).unwrap_or(from);
                moves.insert(to, original);
            }
            let planner = Arc::new(NodePlanner {
                pm: Arc::clone(&self.provider_manager),
                var_defaults: var_defaults.clone(),
                scopes: Arc::new(NodeScopes::new(
                    root_scope().with_graph(graph),
                    &built.scopes,
                )),
                resource_states: Arc::clone(states),
                pre_read: read.clone(),
                prior_states: (moved_rows.iter())
                    .filter_map(|r| {
                        let at = moves.get(&r.address).unwrap_or(&r.address);
                        let prior = match other_type.contains_key(&r.address) {
                            true => StoredInstance::from_row(r).ok()?,
                            false => stored.get(at)?.clone(),
                        };
                        Some((r.address.clone(), prior))
                    })
                    .collect(),
                refresh: opts.refresh,
                destroy: false,
                refresh_only: opts.refresh_only,
                replace: opts.replace.iter().cloned().collect(),
                // Known once nothing waits (see `BuiltGraph::imports`).
                imports: HashMap::new(),
                forgotten: HashSet::new(),
                targets: Some(wanted.clone()),
                data_deps: data_deps(graph),
                nodes: built.nodes.clone(),
                bases: bases_of(graph),
                changes: Default::default(),
                errors: Default::default(),
                checks: Default::default(),
                ephemerals: Arc::clone(&self.ephemerals),
            });
            self.walk_planner(graph, &planner).await?;
            let mut progressed = false;
            for (idx, c) in std::mem::take(&mut *lock(&planner.changes)) {
                if c.planned_state.is_none() {
                    continue;
                }
                let Some(v) = states.get(&c.address) else {
                    continue;
                };
                // A managed resource's planned value goes in only once an expansion reads
                // it: the graph takes a resource's values whole, and one only read on the
                // way may be planned in part (an instance named by its key).
                let data = matches!(graph[idx], DagNode::DataSource { .. });
                let base = graph[idx].base_address();
                if ((data && !waited.contains(base)) || ready.contains(base))
                    && !values.contains_key(&c.address)
                {
                    values.insert(c.address.clone(), v.clone());
                    if !data {
                        used.push(c.clone());
                    }
                    progressed = true;
                }
                if !data && !read.contains_key(&c.address) {
                    if let Some(from) = moves.get(&c.address) {
                        moved_from.insert(c.address.clone(), from.clone());
                    }
                }
                read.entry(c.address.clone()).or_insert(c);
            }
            // Every instance of a resource or none (a data source read only at apply): the
            // graph takes a resource's values whole.
            let complete = wanted
                .iter()
                .filter(|&&i| ready.contains(graph[i].base_address()))
                .all(|&i| values.contains_key(graph[i].address()));
            if !progressed || !complete {
                return Err(error);
            }
        }
    }

    /// [`Self::apply_walk`], then the ephemeral instances it opened closed, whatever its
    /// outcome: a close (or renew) that failed counts as a failed node.
    pub async fn apply(
        &self,
        workspace: &WorkspaceConfig,
        backend: Arc<dyn StateBackend>,
        workspace_id: &str,
        plan: &PlanSummary,
        run_id: Option<&str>,
        checked: impl FnOnce(),
    ) -> Result<ApplySummary> {
        let applied =
            (self.apply_walk(workspace, backend, workspace_id, plan, run_id, checked)).await;
        let closed = self.ephemerals.close_walk(&self.provider_manager).await;
        let mut summary = applied?;
        if let Some((address, e)) = closed {
            summary.failed += 1;
            summary.results.push(NodeResult {
                node_index: NodeIndex::end(),
                address,
                status: NodeStatus::Failed(super::eval::mask_run_secrets(&format!("{e:#}"))),
                outputs: None,
            });
        }
        Ok(summary)
    }

    /// Apply all planned changes using the event-driven DAG walker.
    #[tracing::instrument(
        name = "Apply phase",
        target = "run_span",
        level = "info",
        skip_all,
        fields(oxid.apply.mode = "apply")
    )]
    async fn apply_walk(
        &self,
        workspace: &WorkspaceConfig,
        backend: Arc<dyn StateBackend>,
        workspace_id: &str,
        plan: &PlanSummary,
        // The run its history rows belong to
        run_id: Option<&str>,
        // Called once the plan is known not to be stale, before anything is changed
        checked: impl FnOnce(),
    ) -> Result<ApplySummary> {
        // What the plan's functions read must be what they would read now: nothing is
        // changed otherwise.
        for (path, sha) in &plan.files_read {
            use sha2::Digest;
            let now = std::fs::read(path).map(|d| hex::encode(sha2::Sha256::digest(&d)));
            if now.ok().as_ref() != Some(sha) {
                return Err(crate::state::error::Refused::error(
                    "plan_stale",
                    format!(
                        "{path} (read by a function during plan) changed after this plan was made."
                    ),
                ));
            }
        }
        // As OpenTofu: what provider configurations read is opened again for the apply, and
        // those providers configured again (a token read during plan may have expired).
        if self.ephemerals.take_planned() && self.ephemerals.any_open() {
            self.ephemerals.close_all(&self.provider_manager).await?;
            for p in workspace.providers.iter() {
                if super::ephemeral::reads_ephemeral(workspace, p) {
                    let instance =
                        crate::provider::manager::instance_source(&p.source, p.alias.as_deref());
                    self.provider_manager.stop_provider(&instance).await?;
                }
            }
        }
        // Already running after a plan in this process; a saved plan starts them here.
        self.initialize_providers(workspace).await?;
        super::builtin_provider::set_config_root(std::path::Path::new(&workspace.root_dir));
        let provider_map = build_provider_map(workspace);
        let var_defaults = build_variable_defaults(workspace)?;
        super::journal::scan_for(workspace, &var_defaults);
        let types = self.state_types_of(workspace, &provider_map).await;
        // `plantimestamp()` is the plan's.
        let mut env = super::functions::FnEnv::new(
            super::functions::Phase::Apply,
            plan.plan_timestamp.unwrap_or_else(chrono::Utc::now),
        );
        env.functions = Some(self.provider_functions(workspace));

        let pm = Arc::clone(&self.provider_manager);
        let ws_id = workspace_id.to_string();
        let backend_clone = Arc::clone(&backend);
        // Shared map of completed resource states for cross-resource reference resolution.
        // As each resource completes, its new state is inserted here so dependents can
        // resolve references like `aws_s3_bucket.public_scripts.id`.
        let resource_states: Arc<DashMap<String, Value>> = Arc::new(DashMap::new());
        // Stored states, read once (the run holds locks on everything it changes).
        let mut rows = backend
            .list_resources(
                workspace_id,
                &crate::state::models::ResourceFilter::default(),
            )
            .await?;
        let mut stored_states: HashMap<String, StoredInstance> = rows
            .iter()
            .map(|r| Ok((r.address.clone(), StoredInstance::from_row(r)?)))
            .collect::<Result<_>>()?;
        let root_scope = EvalScope::from_workspace(workspace)
            .with_secrets(stored_secrets(&stored_states))
            .with_types(types)
            .with_fn_env(env);
        // The instances the plan expanded: from the data it read (design 0002, 4.3).
        let built = plan_graph(workspace, &provider_map, &var_defaults, plan, &root_scope)?;
        let (mut graph, node_map) = (built.graph, built.nodes);
        refuse_other_instances(&graph, &node_map, plan)?;
        let scopes = Arc::new(NodeScopes::new(
            root_scope.with_graph(&graph),
            &built.scopes,
        ));

        // The approved plan must be applied to the objects it was made from: refuse if any
        // changed (or moved) address now holds another object (or none), e.g. replaced by
        // another run.
        let unchanged_since_plan = |c: &PlannedChange| {
            let address = c.moved_from.as_ref().unwrap_or(&c.address);
            match (stored_states.get(address), c.prior_version) {
                (None, None) => true,
                // An object moved to another type was planned from what MoveResourceState
                // made of it: its version is what is checked.
                (Some(s), Some(v)) => {
                    s.version == v
                        && (c.moved_object.is_some()
                            || c.prior_fingerprint.is_none_or(|f| f == s.fingerprint))
                }
                _ => false,
            }
        };
        let changing: Vec<&PlannedChange> = plan
            .changes
            .iter()
            .filter(|c| {
                c.moved_from.is_some()
                    || writes_row(c)
                    || !matches!(c.action, ResourceAction::NoOp | ResourceAction::Read)
            })
            .collect();
        // Refused as `plan_stale`; `apply` adds the command that plans again.
        for c in &changing {
            if !unchanged_since_plan(c) {
                return Err(crate::state::error::Refused::error(
                    "plan_stale",
                    format!(
                        "{} changed in state after this plan was made (another run?).",
                        c.moved_from.as_ref().unwrap_or(&c.address)
                    ),
                ));
            }
        }
        // ...and so must the resources those changes read (directly or through data sources):
        // one replaced by another run since would change what is applied.
        let planned: HashMap<&str, &PlannedChange> = plan
            .changes
            .iter()
            .map(|c| (c.address.as_str(), c))
            .collect();
        // The unchanged resources each change reads, with their planned versions: this run does
        // not lock them, so they are checked again just before the change is made. The
        // instances of a fan-out barrier (see `resource_graph::edges_in`), read by every change
        // after it, are checked and listed once and shared.
        use petgraph::visit::EdgeRef;
        type Reads = Vec<Arc<Vec<(String, Option<i64>)>>>;
        type Fan = (Arc<HashSet<NodeIndex>>, Arc<Vec<(String, Option<i64>)>>);
        let read_of =
            |c: &PlannedChange, dep: NodeIndex| -> Result<Option<(String, Option<i64>)>> {
                let Some(p) = planned.get(graph[dep].address()) else {
                    return Ok(None);
                };
                let unchanged =
                    p.action == ResourceAction::NoOp && p.moved_from.is_none() && !writes_row(p);
                // Another apply saved the state this plan refreshed (`save_upgraded_states`):
                // the same object and values, at a new version.
                let saved_as_refreshed = unchanged
                    && stored_states
                        .get(&p.address)
                        .is_some_and(|s| p.prior_state.as_ref() == Some(&s.state));
                if !unchanged_since_plan(p) && !saved_as_refreshed {
                    return Err(crate::state::error::Refused::error(
                        "plan_stale",
                        format!(
                            "{} (read by {}) changed in state after this plan was made \
                     (another run?).",
                            p.address, c.address
                        ),
                    ));
                }
                Ok(unchanged.then(|| {
                    let version = stored_states.get(&p.address).map(|s| s.version);
                    (p.address.clone(), version)
                }))
            };
        let mut read_deps: HashMap<String, Reads> = HashMap::new();
        let mut fans: HashMap<NodeIndex, Option<Fan>> = HashMap::new();
        for c in &changing {
            let Some(&idx) = node_map.get(&c.address) else {
                continue;
            };
            let mut deps = std::collections::HashSet::new();
            let mut shared: Vec<(NodeIndex, Fan)> = Vec::new();
            for e in graph.edges_directed(idx, petgraph::Direction::Incoming) {
                let (s, kind) = (e.source(), *e.weight());
                if !graph[s].is_barrier() || kind == resource_graph::DependencyEdge::Ordering {
                    collect_read_resources(&graph, s, &mut deps);
                    continue;
                }
                let of = || graph.neighbors_directed(s, petgraph::Direction::Incoming);
                let fan = match fans.entry(s) {
                    std::collections::hash_map::Entry::Occupied(f) => f.into_mut(),
                    std::collections::hash_map::Entry::Vacant(f) => {
                        let resources = of().all(|m| matches!(graph[m], DagNode::Resource { .. }));
                        let mut fan = None;
                        if resources {
                            let mut reads = Vec::new();
                            for m in of() {
                                reads.extend(read_of(c, m)?);
                            }
                            fan = Some((Arc::new(of().collect()), Arc::new(reads)));
                        }
                        f.insert(fan)
                    }
                };
                match fan {
                    Some((all, reads)) => {
                        if !shared.iter().any(|(b, _)| *b == s) {
                            shared.push((s, (Arc::clone(all), Arc::clone(reads))));
                        }
                    }
                    None => {
                        for m in of() {
                            collect_read_resources(&graph, m, &mut deps);
                        }
                    }
                }
            }
            deps.retain(|d| !shared.iter().any(|(_, (all, _))| all.contains(d)));
            let mut own = Vec::new();
            for dep in deps {
                own.extend(read_of(c, dep)?);
            }
            let reads = (!own.is_empty()).then(|| Arc::new(own));
            let reads = reads
                .into_iter()
                .chain(shared.into_iter().map(|(_, (_, r))| r));
            let reads: Reads = reads.filter(|r| !r.is_empty()).collect();
            if !reads.is_empty() {
                read_deps
                    .entry(c.address.clone())
                    .or_default()
                    .extend(reads);
            }
        }
        // A read resource another run is changing (it is locked, or journaled by a live run)
        // has no new version yet; the object it read may be the one being replaced.
        let mut seen = HashSet::new();
        let mut read: Vec<String> = (read_deps.values().flatten())
            .filter(|r| seen.insert(Arc::as_ptr(r)))
            .flat_map(|r| r.iter().map(|(a, _)| a.clone()))
            .collect();
        read.sort();
        read.dedup();
        refuse_changing_reads(&*backend, workspace_id, &read, None).await?;
        // The configured providers' cloud identities must be a saved plan's, before anything is
        // written. shortcut: a provider started only for orphans (below) is not compared;
        // start those before this check if that ever matters.
        crate::provenance::check_cloud()?;
        checked();
        let read_deps = Arc::new(read_deps);
        // The approved plan: each apply-time provider plan is compared with it, and unchanged
        // resources pass on the (refreshed) values it was planned with.
        let approved: Arc<HashMap<String, PlannedChange>> = Arc::new(
            plan.changes
                .iter()
                .map(|c| (c.address.clone(), c.clone()))
                .collect(),
        );

        // Moves first (`moved` blocks and implied ones), before anything else is applied:
        // every move of an object within its type in one transaction (a module move is all or
        // nothing); an object moved to another type is written at its new address in place of
        // the old row, each in one transaction.
        let mut moving = Vec::new();
        let mut across = Vec::new();
        for c in &plan.changes {
            let Some(ref from) = c.moved_from else {
                continue;
            };
            let Some(row) = rows.iter().find(|r| r.address == *from) else {
                continue;
            };
            match c.moved_object {
                Some(ref object) => across.push((c, row.clone(), object)),
                // A `moved` block is this configuration's: the row takes its revision (21.3).
                None => moving.push(crate::state::models::Move {
                    from: from.clone(),
                    to: c.address.clone(),
                    expected_version: row.version,
                    revision: Some(crate::revision::stamp(&c.address, run_id)),
                }),
            }
        }
        let versions = match moving.is_empty() {
            true => Vec::new(),
            false => {
                (backend.move_resources(
                    workspace_id,
                    &moving,
                    crate::state::lock::process_holder(),
                ))
                .await?
            }
        };
        let mut moved: Vec<(String, String, i64)> = (moving.iter().zip(versions))
            .map(|(m, v)| (m.from.clone(), m.to.clone(), v))
            .collect();
        for (c, row, object) in across {
            let to = crate::config::address::Address::parse(&c.address)?;
            let mut new_row = crate::state::models::ResourceState::new(
                workspace_id,
                &c.resource_type,
                &to.name,
                &c.address,
            );
            new_row.provider_source = object.provider_source.clone();
            new_row.index_key = to.key.as_ref().map(|k| k.stored());
            new_row.status = row.status.clone();
            new_row.attributes_json = serde_json::to_string(&object.state)?;
            new_row.private = object.private.clone();
            new_row.schema_version = object.schema_version;
            new_row.sensitive_attrs = row.sensitive_attrs.clone();
            new_row.skip_destroy = row.skip_destroy;
            new_row.revision = crate::revision::stamp(&c.address, run_id);
            // The provider's new object (MoveResourceState) is new data; the stored one is not.
            if new_row.attributes_json != row.attributes_json {
                super::journal::assert_no_ephemeral_bytes(&new_row.attributes_json).with_context(
                    || format!("{}: moving {} was refused", c.address, row.address),
                )?;
            }
            let change = |address, write| {
                crate::state::models::BatchWrite::Change(crate::state::models::ChangeCommit {
                    workspace_id,
                    address,
                    run_id,
                    write,
                    history_action: "move",
                    history_attributes: None,
                    clears: crate::state::models::JournalClear::Nothing,
                    journal: None,
                })
            };
            let written = backend
                .commit_batch(
                    &[
                        change(&c.address, RowWrite::Upsert(&new_row, None)),
                        change(&row.address, RowWrite::Delete(row.version)),
                    ],
                    crate::state::lock::process_holder(),
                )
                .await
                .with_context(|| format!("{}: moving {} failed", c.address, row.address))?;
            let version = written.first().copied().flatten().unwrap_or(row.version);
            moved.push((row.address.clone(), c.address.clone(), version));
            let new_stored = StoredInstance::from_row(&new_row)?;
            stored_states.insert(row.address.clone(), new_stored);
        }
        for (from, to, mut version) in moved {
            // A changed `lifecycle { destroy }` of a moved instance (unchanged otherwise, so
            // `save_upgraded_states` would look for it at its old address).
            let skip = plan.changes.iter().find(|c| c.address == to);
            if let Some(skip) = skip.and_then(|c| c.save_skip_destroy) {
                if let Some(mut row) = backend.get_resource(workspace_id, &to).await? {
                    row.skip_destroy = skip;
                    row.updated_at = chrono::Utc::now().to_rfc3339();
                    // Its attributes are the stored ones: nothing new to scan.
                    version = backend
                        .upsert_resource_checked(
                            &row,
                            Some(version),
                            crate::state::lock::process_holder(),
                        )
                        .await
                        .with_context(|| format!("{to}: saving lifecycle.destroy failed"))?;
                }
            }
            // `move_resources` wrote the move's history row with it (design 0008, 22.5).
            info!(from = %from, to = %to, "Moved resource instance");
            if let Some(mut stored) = stored_states.remove(&from) {
                stored.version = version;
                stored_states.insert(to.clone(), stored);
            }
            if let Some(row) = rows.iter_mut().find(|r| r.address == from) {
                row.address = to;
                row.version = version;
            }
        }

        // The run's state writer, from its first write here to the walk's last: a write that
        // fails is the run's failure, with its object in the errored file.
        let writer = StateWriter::new(Arc::clone(&backend), workspace_id, run_id);
        let (mut forgotten, mut imported) = (0, 0);
        let before_walk = async {
            // Forgotten (`removed` blocks): removed from state, never destroyed.
            for c in plan
                .changes
                .iter()
                .filter(|c| c.action == ResourceAction::Forget)
            {
                let Some(version) = stored_states.get(&c.address).map(|s| s.version) else {
                    continue;
                };
                writer
                    .commit(&c.address, RowWrite::Delete(version), "forget", None, None)
                    .await?;
                stored_states.remove(&c.address);
                forgotten += 1;
            }

            // A refresh-only plan's objects as read (history `refresh`), and `import` blocks'
            // objects (history `import`), saved before anything else is applied; each fenced by
            // this run's lock and the row's version (none for an import).
            for c in plan.changes.iter().filter(|c| writes_row(c)) {
                use crate::state::models::action;
                let expected = stored_states.get(&c.address).map(|s| s.version);
                let object = match c.importing {
                    Some(_) => c.prior_state.as_ref(),
                    None => c.planned_state.as_ref(),
                };
                // Gone outside oxid: its row goes, as OpenTofu drops it.
                let Some(object) = object else {
                    if let Some(v) = expected {
                        let write = RowWrite::Delete(v);
                        writer
                            .commit(&c.address, write, action::REFRESH, None, None)
                            .await?;
                    }
                    stored_states.remove(&c.address);
                    continue;
                };
                let history = match &c.importing {
                    Some(i) => {
                        println!("{}: Importing... [id={}]", c.address, i.id);
                        crate::output::json_ui::import_start(&c.address, &i.id);
                        action::IMPORT
                    }
                    None => action::REFRESH,
                };
                let stored_row = rows.iter().find(|r| r.address == c.address);
                let pm = &self.provider_manager;
                let mut row = object_row(pm, workspace_id, c, stored_row, object).await?;
                // An import is written by this configuration; a refresh keeps the row's writer.
                if stored_row.is_none() {
                    row.revision = crate::revision::stamp(&c.address, run_id);
                }
                let attrs = history_attributes(object, &row.sensitive_attrs)?;
                let write = RowWrite::Upsert(&row, expected);
                let version = writer
                    .commit(&c.address, write, history, Some(&attrs), None)
                    .await?;
                row.version = version.unwrap_or(row.version);
                stored_states.insert(c.address.clone(), StoredInstance::from_row(&row)?);
                if let Some(i) = &c.importing {
                    println!("{}: Import complete [id={}]", c.address, i.id);
                    crate::output::json_ui::import_complete(&c.address, &i.id);
                    imported += 1;
                }
            }
            anyhow::Ok(())
        }
        .await;
        if let Err(e) = before_walk {
            let failure = writer.take_failure();
            let Some(state_error) = failure.error else {
                return Err(e);
            };
            return Ok(ApplySummary {
                results: Vec::new(),
                added: 0,
                changed: 0,
                destroyed: 0,
                forgotten,
                forgotten_by_lifecycle: 0,
                failed: 0,
                skipped: 0,
                elapsed_secs: 0,
                is_destroy: false,
                state_error: Some(state_error),
                unsaved: failure.unsaved,
                imported,
                checks: Vec::new(),
            });
        }

        // Build a map of addresses that have actual changes (non-NoOp) with their action
        let changed_addresses: Arc<std::collections::HashMap<String, String>> = Arc::new(
            plan.changes
                .iter()
                .filter(|c| c.action != ResourceAction::NoOp)
                .map(|c| (c.address.clone(), format!("{}", c.action)))
                .collect(),
        );

        // Attributes the plan masks in the new state, saved with it (`state show` and later
        // plans mask them, also once their configuration is gone).
        let plan_sensitive: Arc<HashMap<String, Vec<String>>> = Arc::new(
            plan.changes
                .iter()
                .map(|c| (c.address.clone(), c.new_sensitive.clone()))
                .collect(),
        );

        // Orphans this plan deletes, walked with the configured resources (see `add_orphans`
        // for their order).
        let orphan_set: Arc<std::collections::HashSet<String>> = Arc::new(
            plan.changes
                .iter()
                .filter(|c| c.action == ResourceAction::Delete)
                .map(|c| c.address.clone())
                .collect(),
        );
        let orphans: Vec<&crate::state::models::ResourceState> = orphan_rows(&graph, &rows, &[])
            .into_iter()
            .filter(|r| orphan_set.contains(&r.address))
            .collect();
        check_orphans_prevent_destroy(workspace, &orphans)?;
        self.start_orphan_providers(workspace, &orphan_graph(&orphans, &provider_map))
            .await?;
        add_orphans(
            &mut graph,
            &orphans,
            &provider_map,
            &stored_states,
            &changed_addresses,
        );
        let first_nodes = Arc::new(add_destroy_first(&mut graph, &node_map, plan, &orphan_set)?);
        let stored_states = Arc::new(stored_states);
        // What each delete runs first: orphans, and replacements that destroy their old object.
        let prov = Arc::new(destroy_provisioners_of(
            workspace,
            (plan.changes.iter())
                .filter(|c| matches!(c.action, ResourceAction::Delete | ResourceAction::Replace))
                .filter(|c| !c.forget_prior)
                .map(|c| c.address.as_str()),
        ));
        let orphan_executor = destroy_executor(
            Arc::clone(&self.provider_manager),
            writer.clone(),
            workspace_id.to_string(),
            var_defaults.clone(),
            Arc::clone(&scopes),
            Arc::new(DashMap::new()),
            Arc::clone(&stored_states),
            Arc::clone(&orphan_set),
            Arc::default(),
            Arc::clone(&prov),
        );

        let run_writer = writer.clone();
        // The old objects of create_before_destroy replacements, destroyed in the walk.
        let deposed_nodes = Arc::new(add_deposed(&mut graph, &node_map, plan)?);
        let mut shown = (*changed_addresses).clone();
        for &dx in deposed_nodes.keys() {
            let delete = ResourceAction::Delete.to_string();
            shown.insert(graph[dx].address().to_string(), delete);
        }
        for (&dx, address) in first_nodes.iter() {
            shown.insert(graph[dx].address().to_string(), "-".to_string());
            // Its replacement only creates.
            shown.insert(address.clone(), "+".to_string());
        }
        let changed_for_walker = Arc::new(shown);
        // Replacements whose old objects their `add_destroy_first` nodes destroy: they run only
        // once that succeeded (a failed or stopped destroy skips them).
        let destroyed_first: Arc<HashSet<String>> =
            Arc::new(first_nodes.values().cloned().collect());
        let first_executor = destroy_first_executor(
            Arc::clone(&pm),
            writer.clone(),
            Arc::clone(&first_nodes),
            Arc::clone(&approved),
            Arc::clone(&stored_states),
            Arc::clone(&prov),
            Arc::clone(scopes.root()),
        );
        // Registered by each replacement for its old-object node.
        let deposed_objects: Arc<std::sync::Mutex<HashMap<String, Deposed>>> = Arc::default();
        let destroyed_old: Arc<std::sync::Mutex<HashSet<String>>> = Arc::default();
        let deposed_executor = deposed_executor(
            Arc::clone(&pm),
            writer.clone(),
            Arc::clone(&deposed_nodes),
            Arc::clone(&deposed_objects),
            Arc::clone(&destroyed_old),
        );
        let deposed_list = Arc::clone(&deposed_objects);
        let deposed_of = Arc::clone(&deposed_nodes);
        let first_of = Arc::clone(&first_nodes);
        // The `check` blocks' results, and their scoped data sources that could not be read.
        let check_results: Arc<std::sync::Mutex<Vec<CheckResult>>> = Arc::default();
        let failed_check_reads: Arc<std::sync::Mutex<HashSet<String>>> = Arc::default();
        let (all_checks, all_failed) = (Arc::clone(&check_results), failed_check_reads);
        // A targeted plan evaluated only some checks: apply evaluates those (and those whose
        // scoped data source the plan reads), as OpenTofu prunes the others.
        let planned_checks: Option<Arc<HashSet<String>>> = plan
            .targeted
            .then(|| Arc::new(plan.checks.iter().map(|c| c.address.clone()).collect()));
        let walk_ephemerals = Arc::clone(&self.ephemerals);
        // Create the node executor closure
        let executor: NodeExecutor = Box::new(move |idx: NodeIndex, node: DagNode| {
            if deposed_of.contains_key(&idx) {
                return deposed_executor(idx, node);
            }
            if first_of.contains_key(&idx) {
                return first_executor(idx, node);
            }
            if orphan_set.contains(node.address()) {
                return orphan_executor(idx, node);
            }
            let deposed = Arc::clone(&deposed_list);
            let ephemerals = Arc::clone(&walk_ephemerals);
            let destroyed_first = Arc::clone(&destroyed_first);
            let pm = Arc::clone(&pm);
            let ws_id = ws_id.clone();
            let backend = Arc::clone(&backend_clone);
            let resource_states = Arc::clone(&resource_states);
            let var_defaults = var_defaults.clone();
            let scopes = Arc::clone(&scopes);
            let changed_addresses = Arc::clone(&changed_addresses);
            let stored_states = Arc::clone(&stored_states);
            let plan_sensitive = Arc::clone(&plan_sensitive);
            let writer = writer.clone();
            let approved = Arc::clone(&approved);
            let read_deps = Arc::clone(&read_deps);
            let prov = Arc::clone(&prov);
            let checks = Arc::clone(&all_checks);
            let failed_reads = Arc::clone(&all_failed);
            let planned_checks = planned_checks.clone();

            Box::pin(async move {
                match node {
                    DagNode::Resource {
                        ref address,
                        ref resource_type,
                        ref provider_source,
                        ref config,
                        ref index,
                        ..
                    } => {
                        let eval_ctx = scopes.context(&var_defaults, &resource_states, &node);
                        let schema = pm
                            .get_resource_schema(provider_source, resource_type)
                            .await
                            .ok()
                            .flatten();
                        let stored = stored_states.get(address);
                        // Every write is checked against the row this run loaded under its
                        // locks: a run that lost them (expired, `state unlock`) must not
                        // overwrite what another run wrote since.
                        let mut expected_version = stored.map(|s| s.version);
                        // Skip unchanged resources — just load their state for dependents
                        let Some(planned_action) = changed_addresses.get(address) else {
                            // Refreshed during plan: dependents were planned with these values,
                            // not the stored ones (drift).
                            // Its refreshed state, if changed, is saved after the walk
                            // (`save_upgraded_states`), checked against its row version.
                            let stored_marks = stored
                                .map(|s| s.sensitive_attrs.as_slice())
                                .unwrap_or_default();
                            // A refresh-only plan's object as read (saved above; gone: none).
                            let planned = approved.get(address).and_then(|c| match c.refreshed {
                                true => c.planned_state.clone(),
                                false => c.prior_state.clone(),
                            });
                            if let Some(state) = planned {
                                let typed =
                                    eval_ctx.scope.state_value(address, &state, stored_marks);
                                resource_states.insert(address.clone(), typed);
                                return Ok(Some(state));
                            }
                            if let Some(stored) = stored {
                                let (state, _) = upgrade_stored(
                                    &pm,
                                    provider_source,
                                    resource_type,
                                    stored,
                                    schema.as_deref(),
                                )
                                .await
                                .with_context(|| format!("{}: upgrading state failed", address))?;
                                let typed =
                                    eval_ctx.scope.state_value(address, &state, stored_marks);
                                resource_states.insert(address.clone(), typed);
                                debug!(
                                    event = "resource.skip",
                                    address = %address,
                                    resource_type = %resource_type,
                                    provider = %provider_source,
                                    reason = "no_changes",
                                    "Resource unchanged, skipping apply"
                                );
                                return Ok(Some(state));
                            }
                            return Ok(None);
                        };

                        // Unchanged resources this change reads are not locked: one another run
                        // changed, or started changing, since the start of this apply would give
                        // it stale values. Locks first: a run that locks one and commits after
                        // that is caught by the version check.
                        // shortcut: another run that locks one after these checks, while this
                        // change is in flight, is not caught (a targeted destroy of one locks
                        // this address too, so it is); shared read locks would need a lock mode
                        // in resource_locks, a schema change.
                        if let Some(deps) = read_deps.get(address) {
                            let deps: Vec<&(String, Option<i64>)> =
                                deps.iter().flat_map(|r| r.iter()).collect();
                            let names: Vec<String> = deps.iter().map(|(a, _)| a.clone()).collect();
                            refuse_changing_reads(&*backend, &ws_id, &names, Some(address)).await?;
                            let now = backend.get_resource_versions(&ws_id, &names).await?;
                            let mut changed = None;
                            for (dep, v) in
                                (deps.iter().copied()).filter(|(a, v)| now.get(a) != v.as_ref())
                            {
                                // Another apply saved the state this plan refreshed: same values.
                                let row = backend.get_resource(&ws_id, dep).await?;
                                let saved = row
                                    .map(|r| serde_json::from_str(&r.attributes_json))
                                    .transpose()?;
                                let refreshed =
                                    approved.get(dep).and_then(|c| c.prior_state.as_ref());
                                if v.is_none() || saved.is_none() || saved.as_ref() != refreshed {
                                    changed = Some(dep);
                                    break;
                                }
                            }
                            if let Some(dep) = changed {
                                crate::state::lock::request_stop();
                                anyhow::bail!(
                                    "{dep} (read by {address}) changed in state while this apply \
                                     ran (another run?), so nothing more is applied. Re-run apply."
                                );
                            }
                        }

                        // Checked again before the change, where they must be known.
                        let lc = &config.lifecycle;
                        let kind = format!("{address}: Resource precondition failed");
                        super::eval::check_conditions(&lc.preconditions, &eval_ctx, &kind, true)?;
                        let configured = attributes_to_value(&config.attributes, &eval_ctx)
                            .with_context(|| format!("{}: invalid configuration", address))?;
                        // Its marked values mask provider text and log lines.
                        super::eval::note_marked(&configured);
                        let block = schema.as_deref().and_then(|s| s.get("block"));
                        check_ephemeral(address, &configured, block)?;
                        let user_config = super::eval::to_json(&configured)
                            .with_context(|| format!("{}: invalid configuration", address))?;
                        ensure_known(address, "configuration", &user_config)?;

                        // Pad the prior state with all schema attributes (cty msgpack
                        // needs every key); the configuration is decoded against the schema
                        let pad = |v: &serde_json::Value| match schema {
                            Some(ref s) => build_full_resource_config(v, s),
                            None => v.clone(),
                        };
                        let config_json = decode_for(
                            &pm,
                            provider_source,
                            resource_type,
                            false,
                            (&user_config, Some(&configured)),
                            written_blocks(config),
                        )
                        .await
                        .with_context(|| format!("{address}: invalid configuration"))?;

                        // A planned create ignores any stale row (the object vanished
                        // during refresh); the upsert below overwrites it.
                        let stored = stored.filter(|_| planned_action != "+");
                        // The prior state the approved plan was made from (refreshed, as in
                        // Terraform); the stale check made sure it is this stored object.
                        let approved = approved.get(address);
                        let approved_prior = approved.filter(|c| c.prior_state.is_some());
                        let prior_private = match approved_prior {
                            Some(c) => c.prior_private.as_slice(),
                            None => stored.map(|s| s.private.as_slice()).unwrap_or(&[]),
                        };
                        let mut record_version = None;
                        let prior_state = match stored {
                            Some(stored) => {
                                let (state, version) = upgrade_stored(
                                    &pm,
                                    provider_source,
                                    resource_type,
                                    stored,
                                    schema.as_deref(),
                                )
                                .await
                                .with_context(|| format!("{}: upgrading state failed", address))?;
                                // Or the refresh changed it (see `save_upgraded_states`).
                                record_version =
                                    version.or(approved.and_then(|c| c.upgraded_schema_version));
                                Some(match approved_prior.and_then(|c| c.prior_state.as_ref()) {
                                    Some(prior) => prior.clone(),
                                    None => pad(&state),
                                })
                            }
                            None => None,
                        };

                        let config_json = match prior_state {
                            Some(ref prior) => {
                                ignored_config(&config_json, prior, &lc.ignore_changes)
                            }
                            None => config_json,
                        };
                        let proposed = match prior_state {
                            Some(ref prior) => proposed_state(
                                schema.as_deref(),
                                prior,
                                &config_json,
                                &config.lifecycle.ignore_changes,
                            ),
                            None => config_json.clone(),
                        };

                        // Plan
                        let mut plan_result = pm
                            .plan_resource(
                                provider_source,
                                resource_type,
                                prior_state.as_ref(),
                                Some(&proposed),
                                &config_json,
                                prior_private,
                            )
                            .await
                            .with_context(|| {
                                format!("{}: provider failed to plan the change", address)
                            })?;
                        plan_result.requires_replace = replace_paths(
                            prior_state.as_ref(),
                            plan_result.planned_state.as_ref(),
                            &plan_result.requires_replace,
                        );

                        // An approved replacement stays one, as in OpenTofu, which plans the new
                        // object as a create and keeps the approved action: a force-new value
                        // unknown at plan may turn out unchanged.
                        let approved_replace =
                            approved.is_some_and(|a| a.action == ResourceAction::Replace);
                        // A replacement's create plan checked against the approved one: the one
                        // applied (not planned again, which a provider may answer otherwise).
                        let mut checked_create = None;
                        // Apply only what was approved.
                        if let Some(approved) = approved {
                            let action = match determine_action(
                                prior_state.as_ref(),
                                plan_result.planned_state.as_ref(),
                                &plan_result.requires_replace,
                            ) {
                                // A tainted object is replaced, as plan decided.
                                ResourceAction::NoOp | ResourceAction::Update
                                    if stored.is_some_and(|s| s.tainted) =>
                                {
                                    ResourceAction::Replace
                                }
                                _ if approved_replace => ResourceAction::Replace,
                                a => a,
                            };
                            // A replacement is planned as a create, as plan does.
                            let planned = match action {
                                ResourceAction::Replace => {
                                    let create = pm
                                        .plan_resource(
                                            provider_source,
                                            resource_type,
                                            None,
                                            Some(&config_json),
                                            &config_json,
                                            &[],
                                        )
                                        .await
                                        .with_context(|| {
                                            format!(
                                                "{}: provider failed to plan the replacement",
                                                address
                                            )
                                        })?;
                                    let planned = create.planned_state.clone();
                                    checked_create = Some(create);
                                    planned
                                }
                                _ => plan_result.planned_state.clone(),
                            };
                            check_approved(address, approved, &action, planned.as_ref(), block)?;
                        }
                        // The backstop of the sink checks, before anything is sent: the planned
                        // object and the configuration as a plan holds it (no write-only values).
                        if super::journal::scanning() {
                            let mut held = user_config.clone();
                            if let Some(b) = block {
                                super::objchange::take_write_only(b, &mut held);
                            }
                            (super::journal::assert_no_ephemeral_json(&held))
                                .and_then(|_| {
                                    let planned = plan_result.planned_state.as_ref();
                                    planned.map_or(Ok(()), super::journal::assert_no_ephemeral_json)
                                })
                                .with_context(|| {
                                    format!("{address}: refused before the provider was called")
                                })?;
                        }

                        // A tainted object (a create that failed part way) is replaced.
                        let replace = approved_replace
                            || !plan_result.requires_replace.is_empty()
                            || stored.is_some_and(|s| s.tainted);

                        // `oxid state show` and later plans mask these: the schema's, the
                        // plan's, and those of the values applied (known now: a function of
                        // an unknown may have dropped a mark at plan, as in OpenTofu).
                        let kept = stored.filter(|_| prior_state.is_some() && !replace);
                        let ignore = &config.lifecycle.ignore_changes;
                        let applied_marks = sensitive_marks(&configured);
                        let mut marks = schema
                            .as_deref()
                            .map(schema_sensitive_keys)
                            .unwrap_or_default();
                        marks.extend(plan_sensitive.get(address).into_iter().flatten().cloned());
                        marks.extend(own_marks(&applied_marks, kept, ignore));
                        let marks = crate::state::models::set_safe_marks(
                            &marks,
                            schema.as_deref(),
                            plan_result.planned_state.as_ref().or(prior_state.as_ref()),
                        );
                        // What dependents read: with the parts of a kept value (`kept_parts`).
                        let mut read_marks = marks.clone();
                        if let Some(k) = kept {
                            read_marks.extend(kept_parts(&k.sensitive_attrs, &k.state, ignore));
                        }

                        // If prior state exists and planned state matches it, no changes needed.
                        // Skip apply entirely and just populate the shared state map.
                        if let Some(ref prior) = prior_state {
                            let unchanged = plan_result
                                .planned_state
                                .as_ref()
                                .is_some_and(|p| same_values(p, prior));
                            if unchanged && !replace {
                                // Still save an upgraded (or newly versioned) state, or new
                                // marks (no provider call, as in Terraform). Through the writer:
                                // fenced on this run's lock, which covers the address (apply
                                // locks every changed one; unchanged ones returned above).
                                let row =
                                    backend.get_resource(&ws_id, address).await?.filter(|r| {
                                        record_version.is_some()
                                            || r.sensitive_attrs != marks
                                            || r.skip_destroy != lc.skip_destroy
                                    });
                                if let Some(mut row) = row {
                                    if let Some(version) = record_version {
                                        row.attributes_json = serde_json::to_string(prior)?;
                                        row.private = prior_private.to_vec();
                                        row.schema_version = Some(version);
                                    }
                                    row.sensitive_attrs = marks.clone();
                                    // `lifecycle { destroy }` comes from this configuration.
                                    if row.skip_destroy != lc.skip_destroy {
                                        row.revision =
                                            crate::revision::stamp(address, writer.run_id());
                                    }
                                    row.skip_destroy = lc.skip_destroy;
                                    row.updated_at = chrono::Utc::now().to_rfc3339();
                                    let saved = serde_json::from_str(&row.attributes_json)?;
                                    let attrs = history_attributes(&saved, &row.sensitive_attrs)?;
                                    if super::test_fault("pause-before-save", address) {
                                        tokio::time::sleep(std::time::Duration::from_secs(4)).await;
                                    }
                                    writer
                                        .commit(
                                            address,
                                            RowWrite::Upsert(&row, expected_version),
                                            "update",
                                            Some(&attrs),
                                            None,
                                        )
                                        .await?;
                                }
                                let typed = eval_ctx.scope.state_value(address, prior, &read_marks);
                                resource_states.insert(address.clone(), typed);
                                return Ok(Some(prior.clone()));
                            }
                        }

                        // The row saved for the object the provider returns.
                        let new_row = |state: &serde_json::Value, private: &[u8], status: &str| {
                            let mut row = crate::state::models::ResourceState::new(
                                &ws_id,
                                resource_type,
                                &config.name,
                                address,
                            );
                            row.provider_source = provider_source.to_string();
                            row.status = status.to_string();
                            row.attributes_json = serde_json::to_string(state)?;
                            row.private = private.to_vec();
                            row.schema_version = schema.as_deref().and_then(schema_version_of);
                            row.sensitive_attrs = marks.clone();
                            row.skip_destroy = lc.skip_destroy;
                            row.revision = crate::revision::stamp(address, writer.run_id());
                            row.index_key = match index {
                                Some(crate::config::types::ResourceIndex::Count(i)) => {
                                    Some(i.to_string())
                                }
                                Some(crate::config::types::ResourceIndex::ForEach(k, _)) => {
                                    Some(k.clone())
                                }
                                None => None,
                            };
                            anyhow::Ok(row)
                        };

                        // Old object to destroy after the replacement is saved
                        // (create_before_destroy).
                        let mut destroy_after: Option<serde_json::Value> = None;

                        // History action: a replacement's new object is `replace-create`, its
                        // old one `replace-destroy`.
                        let (action, applied) = match prior_state {
                            Some(ref prior) if replace => {
                                check_prevent_destroy(
                                    address,
                                    &ResourceAction::Replace,
                                    &config.lifecycle,
                                )?;
                                // As planned: `destroy = false` forgets the old object (OpenTofu
                                // 1.12's ForgetThenCreate), else its old-object node destroys it.
                                let forget = approved.map_or(lc.skip_destroy, |a| a.forget_prior);
                                let cbd = !forget
                                    && approved
                                        .map_or(config.lifecycle.create_before_destroy, |a| {
                                            a.create_before_destroy
                                        });
                                if forget {
                                    info!(
                                        address = %address,
                                        "Resource requires replacement — forgetting old (lifecycle.destroy = false), creating new"
                                    );
                                    let write = match expected_version.take() {
                                        Some(v) => RowWrite::Delete(v),
                                        None => RowWrite::Keep,
                                    };
                                    writer.commit(address, write, "forget", None, None).await?;
                                } else if cbd {
                                    info!(
                                        address = %address,
                                        replace_fields = ?plan_result.requires_replace,
                                        "Resource requires replacement — creating new, then destroying old"
                                    );
                                    destroy_after = Some(prior.clone());
                                } else if destroyed_first.contains(address) {
                                    // Destroyed by its own node (`add_destroy_first`), row too.
                                    expected_version = None;
                                } else {
                                    info!(
                                        address = %address,
                                        replace_fields = ?plan_result.requires_replace,
                                        "Resource requires replacement — destroying old, creating new"
                                    );
                                    if let Some(s) = stored {
                                        run_destroy_provisioners(
                                            prov.get(address),
                                            address,
                                            prior,
                                            s,
                                            &eval_ctx.scope,
                                        )
                                        .await?;
                                    }
                                    destroy_instance(
                                        &pm,
                                        &writer,
                                        address,
                                        "delete",
                                        provider_source,
                                        resource_type,
                                        prior,
                                        prior_private,
                                        &config_json,
                                    )
                                    .await
                                    .with_context(|| {
                                        format!("{}: destroying old object failed", address)
                                    })?;
                                    info!(address = %address, "Old resource destroyed");
                                    crate::output::json_ui::replace_destroyed(address);
                                    // The old object is gone: so is its row (checked).
                                    let write = match expected_version.take() {
                                        Some(v) => RowWrite::Delete(v),
                                        None => RowWrite::Keep,
                                    };
                                    writer
                                        .commit(address, write, "replace-destroy", None, None)
                                        .await?;
                                }
                                let created = create_instance(
                                    &pm,
                                    &writer,
                                    address,
                                    provider_source,
                                    resource_type,
                                    &config_json,
                                    checked_create.take(),
                                )
                                .await
                                .with_context(|| {
                                    format!("{}: creating replacement failed", address)
                                });
                                ("replace-create", created)
                            }
                            _ => {
                                // Normal apply (create or in-place update)
                                let apply = pm.apply_resource(
                                    provider_source,
                                    resource_type,
                                    prior_state.as_ref(),
                                    plan_result.planned_state.as_ref(),
                                    &config_json,
                                    &plan_result.planned_private,
                                );
                                let applied = match prior_state {
                                    // Journaled too: an update whose outcome is never saved
                                    // (a crash) is reported by the next run.
                                    Some(_) => (
                                        "update",
                                        writer
                                            .provider_apply(
                                                address,
                                                "update",
                                                prior_state.as_ref(),
                                                apply,
                                            )
                                            .await,
                                    ),
                                    None => (
                                        "create",
                                        writer
                                            .provider_apply(
                                                address,
                                                "create",
                                                plan_result.planned_state.as_ref(),
                                                apply,
                                            )
                                            .await,
                                    ),
                                };
                                (
                                    applied.0,
                                    applied
                                        .1
                                        .with_context(|| format!("{}: apply failed", address)),
                                )
                            }
                        };

                        let mut apply_result = match applied {
                            Ok(r) => r,
                            Err(e) => {
                                // An object the provider made or changed in part is kept, as
                                // in OpenTofu: a new one tainted (replaced by the next apply).
                                let failed = e.downcast_ref::<ApplyFailed>();
                                if let Some((state, private)) = failed
                                    .and_then(|f| Some((f.new_state.as_ref()?, &f.private_data)))
                                {
                                    // Unknowns in a partial result are saved as null, as OpenTofu.
                                    let state = &super::unknown::strip_unknowns(state);
                                    let attrs = history_attributes(state, &marks)?;
                                    let status = match action {
                                        "update" => crate::state::models::status::CREATED,
                                        _ => crate::state::models::status::TAINTED,
                                    };
                                    let row = new_row(state, private, status)?;
                                    writer
                                        .commit(
                                            address,
                                            RowWrite::Upsert(&row, expected_version),
                                            action,
                                            Some(&attrs),
                                            destroy_after.as_ref(),
                                        )
                                        .await
                                        .map_err(|se| anyhow::anyhow!("{e:#}\n{se:#}"))?;
                                    if let Some(ref old) = destroy_after {
                                        // create_before_destroy: as in OpenTofu the partial
                                        // replacement became current; the old object, still
                                        // existing, is also kept in history (no deposed state).
                                        writer
                                            .record_deposed(
                                                address,
                                                old,
                                                &history_attributes(old, &marks)?,
                                            )
                                            .await
                                            .map_err(|he| anyhow::anyhow!("{e:#}\n{he:#}"))?;
                                        return Err(e.context(format!(
                                            "{address}: the replacement was created in part and saved (tainted); \
                                             the old object still exists and must be removed manually (the next \
                                             plan lists it as a pending replace-destroy with its id)"
                                        )));
                                    }
                                }
                                return Err(e);
                            }
                        };

                        ephemeral_answer_fault(address, &mut apply_result.new_state);
                        // create_before_destroy: what its old-object node destroys.
                        let deposed_of = |old| Deposed {
                            provider_source: provider_source.clone(),
                            resource_type: resource_type.clone(),
                            old,
                            private: prior_private.to_vec(),
                            config: config_json.clone(),
                            marks: marks.clone(),
                        };

                        // Store the new state in both the database and the shared map
                        if let Some(ref new_state) = apply_result.new_state {
                            // Insert into shared resource states for dependent resources
                            let typed = eval_ctx.scope.state_value(address, new_state, &read_marks);
                            resource_states.insert(address.clone(), typed.clone());
                            // Its marked values mask provider text and log lines.
                            super::eval::note_marked(&typed);

                            // A new object with create-time provisioners is saved tainted
                            // until they succeed (design 0007, 4.2): a crash in between leaves
                            // it tainted, and the next apply replaces it and runs them again.
                            let provisioners: Vec<&crate::config::types::ProvisionerConfig> =
                                match action {
                                    "update" => Vec::new(),
                                    _ => (config.provisioners.iter())
                                        .filter(|p| {
                                            p.when == crate::config::types::ProvisionerWhen::Create
                                        })
                                        .collect(),
                                };
                            let status = match provisioners.is_empty() {
                                true => crate::state::models::status::CREATED,
                                false => crate::state::models::status::TAINTED,
                            };
                            let mut resource_state =
                                new_row(new_state, &apply_result.private_data, status)?;
                            let attrs = history_attributes(new_state, &marks)?;
                            let version = writer
                                .commit(
                                    address,
                                    RowWrite::Upsert(&resource_state, expected_version),
                                    action,
                                    Some(&attrs),
                                    destroy_after.as_ref(),
                                )
                                .await?;
                            if !provisioners.is_empty() {
                                super::journal::kill_fault("kill-before-provisioners", address);
                                let ctx = eval_ctx.clone().with_self(typed.clone());
                                let connection = config.connection.as_ref();
                                let ran = super::provisioner::run_all(
                                    address,
                                    &provisioners,
                                    connection,
                                    &ctx,
                                )
                                .await;
                                if let Err(e) = ran {
                                    // create_before_destroy: the old object is kept, not
                                    // destroyed (`keep_deposed` records it), as OpenTofu keeps
                                    // it deposed.
                                    if let Some(old) = destroy_after.take() {
                                        lock(&deposed).insert(address.clone(), deposed_of(old));
                                    }
                                    return Err(e.context(format!(
                                        "{address}: the object was created and saved tainted \
                                         (the next apply replaces it)"
                                    )));
                                }
                                // The old object's `replace-destroy` op (create_before_destroy)
                                // stays open until its destroy.
                                resource_state.status =
                                    crate::state::models::status::CREATED.into();
                                writer
                                    .commit_keep_open(
                                        address,
                                        RowWrite::Upsert(&resource_state, version),
                                        crate::state::models::action::UNTAINT,
                                        Some(&attrs),
                                    )
                                    .await?;
                            }
                            // On the new object, saved first (as OpenTofu saves it).
                            let kind = format!("{address}: Resource postcondition failed");
                            let ctx = eval_ctx.clone().with_self(typed);
                            super::eval::check_conditions(&lc.postconditions, &ctx, &kind, true)?;

                            let resource_id =
                                new_state.get("id").and_then(|v| v.as_str()).unwrap_or("");
                            info!(
                                event = "resource.apply.complete",
                                address = %address,
                                resource_type = %resource_type,
                                resource_id = %resource_id,
                                provider = %provider_source,
                                action = %action,
                                workspace = %ws_id,
                                "Resource applied successfully"
                            );
                        } else {
                            // An update's object is still the row in state. A create's journal
                            // row stays: the provider may have made an object it did not return,
                            // so the next run reports the address.
                            if action == "update" {
                                writer.forget(address).await;
                            }
                            // A create or update must return the object (Terraform: "Provider
                            // produced invalid object"). Failing here also leaves a
                            // create_before_destroy old object unregistered: it stays the
                            // object in state, never destroyed with no replacement.
                            anyhow::bail!(
                                "{address}: Provider produced invalid object: the provider \
                                 returned no object (null) for the {action}, without an error. \
                                 This is a bug in the provider; nothing was saved."
                            );
                        }

                        // create_before_destroy: the replacement is saved; its old-object node
                        // destroys the old one once what depends on it has moved off it.
                        if let Some(old) = destroy_after {
                            lock(&deposed).insert(address.clone(), deposed_of(old));
                        }

                        // Saved first so the object is tracked; an unknown here is a provider bug
                        if let Some(ref new_state) = apply_result.new_state {
                            ensure_known(address, "provider result", new_state)?;
                        }

                        Ok(apply_result.new_state)
                    }
                    DagNode::DataSource {
                        ref address,
                        ref resource_type,
                        ref provider_source,
                        ref config,
                        ref scoped_check,
                        ..
                    } => {
                        // Not in the plan: left out by `-target`
                        if !changed_addresses.contains_key(address) {
                            return Ok(None);
                        }
                        // Read during plan: apply uses what the approved plan used, as
                        // Terraform does (a new read can return something else).
                        let eval_ctx = scopes.context(&var_defaults, &resource_states, &node);
                        let mut marks = plan_sensitive.get(address).cloned().unwrap_or_default();
                        // A `check` block's is read again for its assertions.
                        let scoped = approved.get(address).is_some_and(|c| {
                            c.action_reason.as_deref() == Some(READ_BECAUSE_CHECK_NESTED)
                        });
                        if let Some(state) = (approved.get(address))
                            .filter(|_| !scoped)
                            .and_then(|c| c.planned_state.clone())
                        {
                            let typed = eval_ctx.scope.state_value(address, &state, &marks);
                            resource_states.insert(address.clone(), typed);
                            return Ok(Some(state));
                        }
                        let lc = &config.lifecycle;
                        let kind = format!("{address}: Resource precondition failed");
                        super::eval::check_conditions(&lc.preconditions, &eval_ctx, &kind, true)?;
                        let configured = attributes_to_value(&config.attributes, &eval_ctx)
                            .with_context(|| format!("{}: invalid configuration", address))?;
                        super::eval::note_marked(&configured);
                        check_ephemeral(address, &configured, None)?;
                        // The configuration's marks, known now (see the resource's).
                        marks.extend(sensitive_marks(&configured));
                        let user_config = super::eval::to_json(&configured)
                            .with_context(|| format!("{}: invalid configuration", address))?;
                        ensure_known(address, "configuration", &user_config)?;

                        // The configuration decoded against the schema
                        let config_json = decode_for(
                            &pm,
                            provider_source,
                            resource_type,
                            true,
                            (&user_config, Some(&configured)),
                            written_blocks(config),
                        )
                        .await
                        .with_context(|| format!("{address}: invalid configuration"))?;

                        let read = pm
                            .read_data_source_at(
                                provider_source,
                                resource_type,
                                &config_json,
                                Some(address),
                            )
                            .await
                            .with_context(|| format!("{}: reading data source failed", address));
                        let (state, read_marks) = match read {
                            Ok(r) => r,
                            // A `check` block's: a warning, and its check is not evaluated.
                            Err(e) if scoped_check.is_some() => {
                                warn_check_read(address, &e);
                                lock(&failed_reads).insert(address.clone());
                                return Ok(None);
                            }
                            Err(e) => return Err(e),
                        };
                        marks.extend(read_marks);
                        // Store data source state for dependent resources
                        let typed = eval_ctx.scope.state_value(address, &state, &marks);
                        super::eval::note_marked(&typed);
                        resource_states.insert(address.clone(), typed.clone());
                        let kind = format!("{address}: Resource postcondition failed");
                        let ctx = eval_ctx.with_self(typed);
                        super::eval::check_conditions(&lc.postconditions, &ctx, &kind, true)?;
                        Ok(Some(state))
                    }
                    DagNode::Output { .. } => {
                        // Outputs are evaluated after all resources
                        Ok(None)
                    }
                    DagNode::Check {
                        ref address,
                        ref check,
                        ..
                    } => {
                        // Not evaluated when its scoped data source could not be read.
                        let data = check.data.as_ref().map(|d| match node.module() {
                            "" => format!("data.{}.{}", d.resource_type, d.name),
                            m => format!("{m}.data.{}.{}", d.resource_type, d.name),
                        });
                        if data
                            .as_ref()
                            .is_some_and(|d| lock(&failed_reads).contains(d))
                        {
                            return Ok(None);
                        }
                        let read = data.as_ref().is_some_and(|d| approved.contains_key(d));
                        if planned_checks.is_some_and(|p| !p.contains(address) && !read) {
                            return Ok(None);
                        }
                        let ctx = scopes.context(&var_defaults, &resource_states, &node);
                        lock(&checks).push(check_result(address, check, &ctx));
                        Ok(None)
                    }
                    DagNode::Barrier { .. } => Ok(None),
                    DagNode::Ephemeral { .. } => {
                        let ctx = scopes.context(&var_defaults, &resource_states, &node);
                        (ephemerals.open_node(&pm, &node, ctx, &resource_states, true)).await?;
                        Ok(None)
                    }
                }
            })
        });

        let walker = DagWalker::new(self.parallelism);
        let start = std::time::Instant::now();
        let mut results = walker
            .walk_with_filter(
                &graph,
                Arc::new(locating(executor, run_id)),
                crate::dag::walker::WalkMode::Apply,
                Some(changed_for_walker),
            )
            .await?;
        let (deposed, destroyed_old) = (
            std::mem::take(&mut *lock(&deposed_objects)),
            std::mem::take(&mut *lock(&destroyed_old)),
        );
        let kept = keep_deposed(
            &mut results,
            &deposed_nodes,
            &deposed,
            &destroyed_old,
            &run_writer,
        )
        .await;
        // Deposed objects imported from Terraform or OpenTofu state, unless the run stopped.
        let mut deposed_destroyed = 0;
        let stopped = results
            .iter()
            .any(|r| matches!(r.status, NodeStatus::Failed(_)))
            || crate::state::lock::stop_requested();
        if !stopped {
            for (label, done) in destroy_deposed(
                &self.provider_manager,
                &run_writer,
                &*backend,
                &plan.deposed,
            )
            .await
            {
                deposed_destroyed += usize::from(done.is_ok());
                results.push(NodeResult {
                    node_index: NodeIndex::end(),
                    address: label,
                    status: match done {
                        Ok(()) => NodeStatus::Succeeded,
                        Err(e) => NodeStatus::Failed(e),
                    },
                    outputs: None,
                });
            }
        }
        let elapsed_secs = start.elapsed().as_secs();

        let failed = results
            .iter()
            .filter(|r| matches!(r.status, NodeStatus::Failed(_)))
            .count();
        let skipped = results
            .iter()
            .filter(|r| matches!(r.status, NodeStatus::Skipped(_)))
            .count();

        // Count only changes that actually succeeded, by their planned action
        let (mut added, mut changed, mut destroyed) = (0, 0, deposed_destroyed);
        // Replacements whose old objects `add_destroy_first` nodes destroy: counted there.
        let split: HashSet<&String> = first_nodes.values().collect();
        for r in results.iter().filter(|r| r.status == NodeStatus::Succeeded) {
            if first_nodes.contains_key(&r.node_index) {
                destroyed += 1;
                continue;
            }
            let change = plan.changes.iter().find(|c| c.address == r.address);
            match change.map(|c| &c.action) {
                Some(ResourceAction::Create) => added += 1,
                Some(ResourceAction::Replace) if change.is_some_and(|c| c.forget_prior) => {
                    added += 1;
                    forgotten += 1;
                }
                Some(ResourceAction::Replace) => {
                    added += 1;
                    destroyed +=
                        usize::from(!kept.contains(&r.address) && !split.contains(&r.address));
                }
                Some(ResourceAction::Update) => changed += 1,
                Some(ResourceAction::Delete) => destroyed += 1,
                _ => {}
            }
        }

        info!(
            event = "apply.summary",
            added = added,
            changed = changed,
            destroyed = destroyed,
            failed = failed,
            skipped = skipped,
            elapsed_secs = elapsed_secs,
            "Apply complete"
        );
        let actions = plan
            .changes
            .iter()
            .filter(|c| !matches!(c.action, ResourceAction::NoOp | ResourceAction::Read))
            .map(|c| (c.address.as_str(), c.action.word()));
        // A replacement skipped because its own destroy failed (`add_destroy_first`) is
        // recorded with that failure.
        let destroy_failed: HashMap<&str, &NodeStatus> = (results.iter())
            .filter(|r| matches!(r.status, NodeStatus::Failed(_)))
            .filter_map(|r| Some((first_nodes.get(&r.node_index)?.as_str(), &r.status)))
            .collect();
        let recorded: Vec<NodeResult> = (results.iter())
            .map(|r| NodeResult {
                node_index: r.node_index,
                address: r.address.clone(),
                status: (destroy_failed.get(r.address.as_str()))
                    .map_or_else(|| r.status.clone(), |&s| s.clone()),
                outputs: None,
            })
            .collect();
        record_run_resources(&*backend, run_id, &recorded, actions.collect()).await;

        let failure = run_writer.take_failure();
        // As OpenTofu: after the apply's progress, before its summary, also after a failure.
        let mut checks = std::mem::take(&mut *lock(&check_results));
        checks.sort_by_key(|c| node_map.get(&c.address).copied());
        crate::output::json_ui::check_results(&checks);
        if !crate::output::json_ui::enabled() {
            crate::output::formatter::print_check_results(&checks);
        }
        Ok(ApplySummary {
            results,
            added,
            changed,
            destroyed,
            forgotten,
            forgotten_by_lifecycle: 0,
            failed,
            skipped,
            elapsed_secs,
            is_destroy: false,
            state_error: failure.error,
            unsaved: failure.unsaved,
            imported,
            checks,
        })
    }

    /// Destroy resources in reverse dependency order: all of them, or with `targets` the
    /// targets and their dependents (see [`destroy_addresses`]). Instances in state that the
    /// configuration no longer declares are destroyed first. With `refreshed`, each is deleted
    /// from its refreshed object, and those gone outside oxid are only removed from state.
    #[tracing::instrument(
        name = "Apply phase",
        target = "run_span",
        level = "info",
        skip_all,
        fields(oxid.apply.mode = "destroy")
    )]
    pub async fn destroy(
        &self,
        workspace: &WorkspaceConfig,
        backend: Arc<dyn StateBackend>,
        workspace_id: &str,
        targets: &[String],
        // The run its history rows belong to
        run_id: Option<&str>,
        // Objects refreshed for this destroy (`None`: `-refresh=false`, from stored state)
        refreshed: Option<&Refreshed>,
    ) -> Result<ApplySummary> {
        let none = &[];
        self.destroy_excluding(
            workspace,
            backend,
            workspace_id,
            (targets, none),
            run_id,
            refreshed,
        )
        .await
    }

    /// [`Self::destroy`] with `-exclude` too (`(targets, excludes)`): what the excluded depend
    /// on stays, as [`destroy_addresses`] selects.
    pub async fn destroy_excluding(
        &self,
        workspace: &WorkspaceConfig,
        backend: Arc<dyn StateBackend>,
        workspace_id: &str,
        (targets, excludes): (&[String], &[String]),
        run_id: Option<&str>,
        refreshed: Option<&Refreshed>,
    ) -> Result<ApplySummary> {
        let provider_map = build_provider_map(workspace);
        let var_defaults = build_variable_defaults(workspace)?;
        super::journal::scan_for(workspace, &var_defaults);

        // Current state, for prevent_destroy and for evaluating configs that
        // reference other resources.
        let resource_states: Arc<DashMap<String, Value>> = Arc::new(DashMap::new());
        let mut stored_states = HashMap::new();
        let mut rows = backend
            .list_resources(
                workspace_id,
                &crate::state::models::ResourceFilter::default(),
            )
            .await?;
        let built = state_graph(workspace, &rows, true)?;
        let graph = built.graph;
        // At the addresses plan moves them to (`x` <-> `x[0]`), so `prevent_destroy` applies.
        let moves = implied_moves(&graph, &mut rows);
        // Refreshed objects are deleted as they are now; those gone are only removed from state.
        let mut gone = HashMap::new();
        for res in &rows {
            let mut stored = StoredInstance::from_row(res)?;
            if let Some(current) = refreshed.and_then(|r| r.get(&res.address)) {
                anyhow::ensure!(
                    current.version == stored.version,
                    "{}: state changed after it was refreshed (another run?). Re-run destroy.",
                    res.address
                );
                match current.state.is_null() {
                    true => {
                        let row = moves.get(&res.address).unwrap_or(&res.address);
                        gone.insert(res.address.clone(), (row.clone(), stored.version));
                    }
                    false => stored = current.clone(),
                }
            }
            stored_states.insert(res.address.clone(), stored);
        }
        let types = self.state_types_of(workspace, &provider_map).await;
        let mut env =
            super::functions::FnEnv::new(super::functions::Phase::Apply, chrono::Utc::now());
        env.functions = Some(self.provider_functions(workspace));
        let mut root = EvalScope::from_workspace(workspace)
            .with_graph(&graph)
            .with_secrets(stored_secrets(&stored_states))
            .with_types(types)
            .with_fn_env(env);
        root.destroying = true;
        let scopes = Arc::new(NodeScopes::new(root, &built.scopes));
        for (address, stored) in &stored_states {
            let state =
                (scopes.root()).state_value(address, &stored.state, &stored.sensitive_attrs);
            resource_states.insert(address.clone(), state);
        }
        // `removed` blocks without `destroy = true`: only forgotten, as those gone outside oxid.
        let forget = forgotten_rows(workspace, &graph, &rows)?;
        let selected = destroy_addresses_in(&graph, targets, excludes, &managed_addresses(&rows));
        let forgotten = selected.iter().filter(|a| forget.contains_key(*a)).count();
        let forgotten_by_lifecycle = (selected.iter())
            .filter(|a| forget.get(*a).is_some_and(Option::is_some))
            .count();
        for a in selected.iter().filter(|a| forget.contains_key(*a)) {
            if let Some(r) = rows.iter().find(|r| &r.address == a) {
                let row = moves.get(a).unwrap_or(a).clone();
                gone.entry(a.clone()).or_insert((row, r.version));
            }
        }
        let to_destroy: Arc<std::collections::HashSet<String>> = Arc::new(
            selected
                .into_iter()
                .filter(|a| !gone.contains_key(a))
                .collect(),
        );
        let stored_states = Arc::new(stored_states);
        check_destroy_prevent_destroy(&graph, &to_destroy)?;
        // Orphans: protected while their resource block is still configured (as in Terraform).
        let orphans: Vec<&crate::state::models::ResourceState> = orphan_rows(&graph, &rows, &[])
            .into_iter()
            .filter(|r| to_destroy.contains(&r.address))
            .collect();
        check_orphans_prevent_destroy(workspace, &orphans)?;
        let orphan_graph = orphan_graph(&orphans, &provider_map);

        // For destroy, we reverse the graph edges so dependents are destroyed first
        let mut reverse_graph = petgraph::graph::DiGraph::new();
        let mut idx_map: HashMap<NodeIndex, NodeIndex> = HashMap::new();

        for idx in graph.node_indices() {
            let new_idx = reverse_graph.add_node(graph[idx].clone());
            idx_map.insert(idx, new_idx);
        }

        for edge in graph.edge_indices() {
            if let Some((from, to)) = graph.edge_endpoints(edge) {
                // Reverse the edge direction
                reverse_graph.add_edge(
                    idx_map[&to],
                    idx_map[&from],
                    crate::dag::resource_graph::DependencyEdge::Explicit,
                );
            }
        }

        self.initialize_providers(workspace).await?;
        self.start_orphan_providers(workspace, &orphan_graph)
            .await?;

        let writer = StateWriter::new(Arc::clone(&backend), workspace_id, run_id);
        // Queued together so the writer batches them. A failed write is recorded in `writer`
        // and stops the walks below.
        futures::future::join_all(gone.values().map(|(row, version)| {
            writer.commit(row, RowWrite::Delete(*version), "forget", None, None)
        }))
        .await;
        let prov = destroy_provisioners_of(workspace, to_destroy.iter().map(String::as_str));
        let executor = destroy_executor(
            Arc::clone(&self.provider_manager),
            writer.clone(),
            workspace_id.to_string(),
            var_defaults,
            scopes,
            resource_states,
            stored_states,
            Arc::clone(&to_destroy),
            Arc::new(moves),
            Arc::new(prov),
        );
        let executor = Arc::new(locating(executor, run_id));

        // Progress is shown only for what is destroyed.
        let shown: Arc<HashMap<String, String>> = Arc::new(
            to_destroy
                .iter()
                .map(|a| (a.clone(), ResourceAction::Delete.to_string()))
                .collect(),
        );
        let walker = DagWalker::new(self.parallelism);
        let start = std::time::Instant::now();
        let mut results = walker
            .walk_with_filter(
                &orphan_graph,
                Arc::clone(&executor),
                crate::dag::walker::WalkMode::Destroy,
                Some(Arc::clone(&shown)),
            )
            .await?;
        // An orphan may live inside a configured resource (a removed subnet of a kept VPC):
        // stop if one could not be destroyed.
        if results.iter().all(|r| r.status == NodeStatus::Succeeded) {
            results.extend(
                walker
                    .walk_with_filter(
                        &reverse_graph,
                        executor,
                        crate::dag::walker::WalkMode::Destroy,
                        Some(shown),
                    )
                    .await?,
            );
        }
        // A whole destroy destroys the deposed objects too, once everything else is gone.
        let mut deposed_destroyed = 0;
        let whole = targets.is_empty() && excludes.is_empty();
        if whole && results.iter().all(|r| r.status == NodeStatus::Succeeded) {
            let deposed = deposed_changes(&*backend, workspace_id).await?;
            for (label, done) in
                destroy_deposed(&self.provider_manager, &writer, &*backend, &deposed).await
            {
                deposed_destroyed += usize::from(done.is_ok());
                results.push(NodeResult {
                    node_index: NodeIndex::end(),
                    address: label,
                    status: match done {
                        Ok(()) => NodeStatus::Succeeded,
                        Err(e) => NodeStatus::Failed(e),
                    },
                    outputs: None,
                });
            }
        }
        let elapsed_secs = start.elapsed().as_secs();

        let destroyed = deposed_destroyed
            + results
                .iter()
                .filter(|r| r.status == NodeStatus::Succeeded && to_destroy.contains(&r.address))
                .count();
        let failed = results
            .iter()
            .filter(|r| matches!(r.status, NodeStatus::Failed(_)))
            .count();
        let skipped = results
            .iter()
            .filter(|r| matches!(r.status, NodeStatus::Skipped(_)))
            .count();
        let actions = to_destroy
            .iter()
            .map(|a| (a.as_str(), ResourceAction::Delete.word()));
        record_run_resources(&*backend, run_id, &results, actions.collect()).await;

        let failure = writer.take_failure();
        Ok(ApplySummary {
            results,
            added: 0,
            changed: 0,
            destroyed,
            forgotten,
            forgotten_by_lifecycle,
            failed,
            skipped,
            elapsed_secs,
            is_destroy: true,
            state_error: failure.error,
            unsaved: failure.unsaved,
            imported: 0,
            checks: Vec::new(),
        })
    }

    /// Refresh (ReadResource) the stored objects at `addresses` before a destroy, as Terraform
    /// and OpenTofu do, `parallelism` at a time. Read-only: any failure fails the destroy
    /// before anything is deleted. See [`Refreshed`].
    pub async fn refresh_for_destroy(
        &self,
        workspace: &WorkspaceConfig,
        rows: &[crate::state::models::ResourceState],
        addresses: &[String],
    ) -> Result<Refreshed> {
        let built = state_graph(workspace, rows, true)?;
        self.refresh_rows(&built.graph, &built.nodes, workspace, rows, addresses, true)
            .await
    }

    /// [`Self::refresh_for_destroy`] with the destroy graph `graph` (nodes by address `node_map`).
    async fn refresh_rows(
        &self,
        graph: &resource_graph::ResourceGraph,
        node_map: &HashMap<String, NodeIndex>,
        workspace: &WorkspaceConfig,
        rows: &[crate::state::models::ResourceState],
        addresses: &[String],
        // For a destroy (says so of the objects gone); else a refresh-only plan's orphans.
        destroying: bool,
    ) -> Result<Refreshed> {
        use futures::StreamExt;
        let provider_map = build_provider_map(workspace);
        let wanted: HashSet<&str> = addresses.iter().map(String::as_str).collect();
        let orphans: Vec<_> = orphan_rows(graph, rows, &[])
            .into_iter()
            .filter(|r| wanted.contains(r.address.as_str()))
            .collect();
        self.initialize_providers(workspace).await?;
        self.refuse_missing_provider_instances(graph).await?;
        self.start_orphan_providers(workspace, &orphan_graph(&orphans, &provider_map))
            .await?;

        let pm = &self.provider_manager;
        let provider_map = &provider_map;
        let mut read: Vec<(&String, Result<StoredInstance>)> =
            futures::stream::iter(rows.iter().filter(|r| wanted.contains(r.address.as_str())))
                .map(|row| async move {
                    let address = &row.address;
                    let read = async {
                        let source = match node_map.get(address).map(|&i| &graph[i]) {
                            Some(DagNode::Resource {
                                provider_source, ..
                            }) => provider_source.clone(),
                            _ => stored_provider_instance(row, provider_map),
                        };
                        let mut stored = StoredInstance::from_row(row)?;
                        let schema = pm
                            .get_resource_schema(&source, &row.resource_type)
                            .await
                            .ok()
                            .flatten();
                        let (state, _) = upgrade_stored(
                            pm,
                            &source,
                            &row.resource_type,
                            &stored,
                            schema.as_deref(),
                        )
                        .await
                        .with_context(|| format!("{}: upgrading state failed", address))?;
                        let padded = match schema {
                            Some(ref s) => build_full_resource_config(&state, s),
                            None => state,
                        };
                        let id = padded
                            .get("id")
                            .and_then(|v| v.as_str())
                            .map(|id| format!(" [id={}]", id))
                            .unwrap_or_default();
                        println!("{}: {}{}", address, "Refreshing state...".dimmed(), id);
                        let masked = stored.sensitive_attrs.clone();
                        crate::output::json_ui::refresh_start(address, &padded, &masked);
                        let read = pm
                            .read_resource(&source, &row.resource_type, &padded, &stored.private)
                            .await
                            .with_context(|| format!("{}: refreshing state failed", address))?;
                        crate::output::json_ui::refresh_complete(
                            address,
                            read.new_state.as_ref(),
                            &masked,
                        );
                        match &read.new_state {
                            None => crate::output::json_ui::record_drift(address, "delete"),
                            Some(r) if *r != padded => {
                                crate::output::json_ui::record_drift(address, "update")
                            }
                            _ => {}
                        }
                        match read.new_state {
                            Some(current) => stored.state = current,
                            None => {
                                if destroying {
                                    println!(
                                "{}: {}",
                                address,
                                "No longer exists (deleted outside oxid): nothing to destroy"
                                    .yellow()
                            );
                                }
                                stored.state = serde_json::Value::Null;
                            }
                        }
                        stored.private = read.private;
                        // Read at the provider's schema version (upgraded above)
                        if let Some(v) = schema.as_deref().and_then(schema_version_of) {
                            stored.schema_version = Some(v);
                        }
                        anyhow::Ok(stored)
                    };
                    (address, read.await)
                })
                .buffer_unordered(self.parallelism.max(1))
                .collect()
                .await;
        // Every read finishes, and the error reported is the first by address, not by timing.
        read.sort_by(|a, b| a.0.cmp(b.0));
        read.into_iter().map(|(a, r)| Ok((a.clone(), r?))).collect()
    }

    /// OpenTofu's refusal of a resource or data source instance whose provider `for_each`
    /// instance is not configured (its key is not in the provider's `for_each`).
    async fn refuse_missing_provider_instances(
        &self,
        graph: &resource_graph::ResourceGraph,
    ) -> Result<()> {
        for node in graph.node_weights() {
            let (DagNode::Resource {
                address,
                provider_source,
                ..
            }
            | DagNode::DataSource {
                address,
                provider_source,
                ..
            }) = node
            else {
                continue;
            };
            self.refuse_missing_instance(address, provider_source)
                .await?;
        }
        Ok(())
    }

    /// [`Self::instance_not_present`] when `instance` is one of a provider `for_each`
    /// configuration that is not running.
    async fn refuse_missing_instance(&self, what: &str, instance: &str) -> Result<()> {
        if is_keyed_instance(instance) && !self.provider_manager.is_running(instance).await? {
            anyhow::bail!("{}", self.instance_not_present(what, instance)?);
        }
        Ok(())
    }

    /// The provider instance `configured` to record for the unchanged stored `row`, when it is
    /// another than the row's (on either default registry, one provider is the same, unless
    /// the configuration names the registry: then rows imported from the other one move to it,
    /// so the workspace keeps one).
    fn moved_provider(
        &self,
        row: &crate::state::models::ResourceState,
        configured: &str,
        provider_map: &HashMap<String, String>,
    ) -> Option<String> {
        use crate::state::models::{DEFAULT_PROVIDER_HOST, OPENTOFU_PROVIDER_HOST};
        let pm = &self.provider_manager;
        let named_host = crate::provider::manager::split_instance(configured)
            .0
            .split('/')
            .count()
            == 3;
        let key = |i: &str| {
            (pm.instance_key(i).ok()).map(|k| match named_host {
                true => k,
                false => k.replace(OPENTOFU_PROVIDER_HOST, DEFAULT_PROVIDER_HOST),
            })
        };
        // The row's own record (not the configured twin [`stored_provider_instance`] maps it to).
        let recorded = crate::state::models::provider_instance(&row.provider_source);
        let stored = match recorded.is_empty() {
            true => key(&stored_provider_instance(row, provider_map))?,
            false => key(&configured_instance(recorded))?,
        };
        (key(configured)? != stored).then(|| configured.to_string())
    }

    /// OpenTofu's "Provider instance not present" for `address`, whose provider instance
    /// `instance` (`hashicorp/aws.r["x"]`) is not configured.
    fn instance_not_present(&self, address: &str, instance: &str) -> Result<String> {
        let key = self.provider_manager.instance_key(instance)?;
        let (source, alias) = crate::provider::manager::split_instance(&key);
        let at = format!("provider[\"{source}\"].{}", alias.unwrap_or_default());
        Ok(format!(
            "Provider instance not present: To work with {address} its original provider \
             instance at {at} is required, but it has been removed. This occurs when an element \
             is removed from the provider configuration's for_each collection while objects \
             created by that the associated provider instance still exist in the state. Re-add \
             the for_each element to destroy {address}, after which you can remove the provider \
             configuration again.\n\nThis is commonly caused by using the same for_each \
             collection both for a resource (or its containing module) and its associated \
             provider configuration. To successfully remove an instance of a resource it must \
             be possible to remove the corresponding element from the resource's for_each \
             collection while retaining the corresponding element in the provider's for_each \
             collection."
        ))
    }

    /// Start the providers of orphaned instances that no configured resource uses, from the
    /// provider recorded in state. An aliased provider still needs its `provider` block.
    async fn start_orphan_providers(
        &self,
        workspace: &WorkspaceConfig,
        orphans: &resource_graph::ResourceGraph,
    ) -> Result<()> {
        let pm = &self.provider_manager;
        for node in orphans.node_weights() {
            let DagNode::Resource {
                address,
                provider_source,
                ..
            } = node
            else {
                continue;
            };
            let running = pm.list_running().await;
            let key = pm.instance_key(provider_source)?;
            // The built-in provider runs in process.
            if running.contains(&key) || super::builtin_provider::is_builtin(&key) {
                continue;
            }
            // Configured in a module no longer called: OpenTofu's error.
            if crate::provider::manager::instance_module(provider_source).is_some() {
                anyhow::bail!(
                    "Provider configuration not present: To work with {address} its original provider configuration at {provider_source} is required, but it has been removed. This occurs when a provider configuration is removed while objects created by that provider still exist in the state. Re-add the provider configuration to destroy {address}, after which you can remove the provider configuration again."
                );
            }
            let (source, alias) = crate::provider::manager::split_instance(provider_source);
            if is_keyed_instance(provider_source) {
                anyhow::bail!("{}", self.instance_not_present(address, provider_source)?);
            }
            if let Some(alias) = alias {
                anyhow::bail!(
                    "{address} is no longer in the configuration, and destroying it needs its provider configuration `{source}` with alias `{alias}`: keep that `provider` block until it is destroyed"
                );
            }
            let key = pm.instance_key(source)?;
            let required = workspace
                .terraform_settings
                .iter()
                .flat_map(|tf| tf.required_providers.values())
                .find(|r| pm.instance_key(&r.source).ok().as_deref() == Some(key.as_str()));
            // State rows name the provider to run: only one the configuration or the lock
            // file already trusts, so a tampered row cannot make oxid download another.
            if required.is_none() && !pm.is_locked(source)? {
                anyhow::bail!(
                    "{address} is no longer in the configuration, and its provider `{source}` (recorded in state) is neither in `required_providers` nor in .terraform.lock.hcl: add it to `required_providers` to destroy it"
                );
            }
            let version = required
                .and_then(|r| r.version.clone())
                .unwrap_or_else(|| ">= 0.0.0".to_string());
            info!(provider = %source, version = %version, "Initializing provider for orphaned resources");
            pm.start_provider(source, &version, |schema| {
                build_full_provider_config(&serde_json::json!({}), schema, None)
            })
            .await
            .with_context(|| {
                format!("Failed to initialize provider {source} (to destroy {address})")
            })?;
        }
        Ok(())
    }

    /// Start and configure every provider instance the workspace uses: one per `provider`
    /// block (aliases included) plus an unconfigured one for providers used without a block.
    /// Instances install or re-verify their package (one at a time per provider), start, load
    /// schemas and configure concurrently.
    /// Scan this run's writes for the root module's ephemeral inputs (see
    /// [`super::journal::scan_for`]), as plan and apply do: for `import resource`.
    pub fn scan_ephemeral_inputs(workspace: &WorkspaceConfig) -> Result<()> {
        super::journal::scan_for(workspace, &build_variable_defaults(workspace)?);
        Ok(())
    }

    pub async fn initialize_providers(&self, workspace: &WorkspaceConfig) -> Result<()> {
        use crate::provider::manager::instance_source;
        use futures::{StreamExt, TryStreamExt};

        refuse_builtin_unsupported(workspace)?;
        // Build variable defaults map for resolving var.xxx / local.xxx references
        let var_defaults = build_variable_defaults(workspace)?;
        // A provider's configuration may call another's functions. Not the fallback host:
        // what it finds before the providers run is not what later evaluations should get.
        let host = super::provider_functions::ProviderFunctions::new(
            Arc::clone(&self.provider_manager),
            workspace,
        );
        let env = super::functions::FnEnv {
            functions: Some(Arc::new(host)),
            ..Default::default()
        };
        let ctx = EvalContext::plan_only(var_defaults)
            .with_scope(Arc::new(EvalScope::from_workspace(workspace)))
            .with_fn_env(env);
        // Configured once the ephemeral resources their configurations read are open: each
        // instance (block, alias, instance key).
        let mut deferred: Vec<(
            &crate::config::types::ProviderConfig,
            Option<String>,
            Option<ResourceIndex>,
        )> = Vec::new();

        // (instance source, version constraint, label for errors, user config, block paths)
        type Instance<'w> = (
            String,
            String,
            String,
            serde_json::Value,
            Option<&'w HashSet<String>>,
        );
        let mut instances: Vec<Instance> = Vec::new();
        // Connection keys, so `hashicorp/aws` and `registry.terraform.io/hashicorp/aws` match
        let mut keys = std::collections::HashSet::new();
        let pm = &self.provider_manager;
        // A `for_each` block is one instance per key (`aws.r["x"]`), each configured with its
        // `each`.
        let mut blocks = Vec::new();
        for provider in &workspace.providers {
            match resource_graph::provider_instances(provider, &workspace.locals, &ctx)? {
                None => blocks.push((provider, provider.alias.clone(), None)),
                Some(each) => blocks.extend(each.into_iter().map(|(k, v)| {
                    let alias = format!(
                        "{}{}",
                        provider.alias.as_deref().unwrap_or(""),
                        resource_graph::provider_key_text(&k)
                    );
                    let index = crate::config::types::ResourceIndex::ForEach(k, Arc::new(v));
                    (provider, Some(alias), Some(index))
                })),
            }
        }
        for (provider, alias, index) in blocks {
            let label = match alias {
                Some(ref alias) => format!("{}.{}", provider.name, alias),
                None => provider.name.clone(),
            };
            let instance = instance_source(&provider.source, alias.as_deref());
            if !keys.insert(pm.instance_key(&instance)?) {
                anyhow::bail!(
                    "duplicate provider configuration `{}`: give each extra `provider \"{}\"` block a distinct alias",
                    label,
                    provider.name
                );
            }
            if super::ephemeral::reads_ephemeral(workspace, provider) {
                deferred.push((provider, alias.clone(), index.clone()));
                continue;
            }
            let configured =
                attributes_to_value(&provider.config, &ctx.clone().with_index(index.as_ref()))
                    .with_context(|| format!("provider \"{}\": invalid configuration", label))?;
            // Its marked values mask provider text and log lines (Configure's included).
            super::eval::note_marked(&configured);
            let user_config = super::eval::to_json(&configured)
                .with_context(|| format!("provider \"{}\": invalid configuration", label))?;
            let version = provider
                .version_constraint
                .clone()
                .unwrap_or_else(|| ">= 0.0.0".to_string());
            instances.push((
                instance,
                version,
                label,
                user_config,
                provider.block_paths.as_ref(),
            ));
        }

        // The `provider` blocks of child modules that are their own (not standing for a
        // configuration passed in), each one instance written as tfstate writes it
        // (`module.a.provider["registry.terraform.io/hashicorp/aws"]`), configured in the
        // module's scope (a module with a non-empty block has one instance, design 0002 4.3).
        let tree = config_tree(workspace);
        for (path, ws) in tree.iter().skip(1) {
            let (call_path, name) = path
                .rsplit_once(".module.")
                .map_or_else(|| ("", path.trim_start_matches("module.")), |(c, n)| (c, n));
            let caller = tree.iter().find(|(p, _)| p == call_path).map(|(_, w)| *w);
            let passed = caller
                .and_then(|c| c.modules.iter().find(|m| m.name == name))
                .map(|m| &m.providers);
            let local = build_provider_map(ws);
            for provider in &ws.providers {
                let key = match &provider.alias {
                    Some(a) => format!("{}.{a}", provider.name),
                    None => provider.name.clone(),
                };
                if passed.is_some_and(|p| p.contains_key(&key)) {
                    continue;
                }
                let source = local
                    .get(&provider.name)
                    .cloned()
                    .unwrap_or_else(|| format!("hashicorp/{}", provider.name));
                let mut instance = format!("{path}.provider[\"{}\"]", provider_fqn(&source));
                if let Some(a) = &provider.alias {
                    instance.push_str(&format!(".{a}"));
                }
                let label = format!("{path}.provider.{key}");
                if !keys.insert(pm.instance_key(&instance)?) {
                    continue;
                }
                let user_config = match provider.config.is_empty() {
                    true => serde_json::json!({}),
                    false => {
                        let mut mctx = ctx.clone();
                        for step in path
                            .split(".module.")
                            .map(|s| s.trim_start_matches("module."))
                        {
                            mctx = mctx.module_instance(step, None).with_context(|| {
                                format!("{label}: the module instance is not known")
                            })?;
                        }
                        let configured = attributes_to_value(&provider.config, &mctx)
                            .with_context(|| format!("{label}: invalid configuration"))?;
                        super::eval::note_marked(&configured);
                        super::eval::to_json(&configured)
                            .with_context(|| format!("{label}: invalid configuration"))?
                    }
                };
                let version = provider
                    .version_constraint
                    .clone()
                    .unwrap_or_else(|| version_constraint(workspace, &source));
                instances.push((
                    instance,
                    version,
                    label,
                    user_config,
                    provider.block_paths.as_ref(),
                ));
            }
        }

        // Providers used by resources but without a `provider` block get an empty config;
        // an alias must have its block.
        let provider_map = build_provider_map(workspace);
        for r in workspace
            .resources
            .iter()
            .chain(&workspace.data_sources)
            .chain(scoped(workspace))
            .chain(&workspace.ephemerals)
        {
            let local_name = resource_graph::provider_local_name(r);
            let configuration =
                (r.provider_ref.as_deref()).map(|p| resource_graph::split_provider_key(p).0);
            if let Some((_, alias)) = configuration.and_then(|p| p.split_once('.')) {
                if !workspace
                    .providers
                    .iter()
                    .any(|p| p.name == local_name && p.alias.as_deref() == Some(alias))
                {
                    anyhow::bail!(
                        "{}.{}: provider `{}.{}` is not configured; add a `provider \"{}\"` block with `alias = \"{}\"`",
                        r.resource_type,
                        r.name,
                        local_name,
                        alias,
                        local_name,
                        alias
                    );
                }
            }
        }
        // Every module's resources, by the configuration the tree gives them (checked when
        // the graph is built): the root's implied defaults start unconfigured.
        let providers = resource_graph::ModuleProviders::new(workspace, &provider_map)?;
        for (path, ws) in &tree {
            for r in ws
                .resources
                .iter()
                .chain(&ws.data_sources)
                .chain(scoped(ws))
                .chain(&ws.ephemerals)
            {
                let source = match path.as_str() {
                    "" => resource_graph::resolve_provider_source(r, &provider_map),
                    p => providers.resolve(p, r)?,
                };
                if source.starts_with("module.")
                    || crate::provider::manager::split_instance(&source)
                        .1
                        .is_some()
                {
                    continue; // a `provider` block's, started above
                }
                if !keys.insert(pm.instance_key(&source)?) {
                    continue;
                }
                let version = version_constraint(workspace, &source);
                instances.push((source.clone(), version, source, serde_json::json!({}), None));
            }
        }

        let mut batch = instances;
        loop {
            futures::stream::iter(&batch)
                .map(
                    |(instance, version, label, user_config, blocks)| async move {
                        info!(provider = %label, version = %version, "Initializing provider");
                        pm.start_provider(instance, version, |schema| {
                            build_full_provider_config(user_config, schema, *blocks).with_context(
                                || format!("provider \"{}\": invalid configuration", label),
                            )
                        })
                        .await
                        .with_context(|| format!("Failed to initialize provider {}", label))
                    },
                )
                // Each instance is a provider process (hundreds of MB for AWS): start a few at
                // a time.
                .buffer_unordered(self.parallelism.clamp(1, 4))
                .try_collect::<Vec<()>>()
                .await?;
            if deferred.is_empty() {
                return Ok(());
            }
            // Those whose ephemeral resources' providers are all started, in rounds; what they
            // read is opened with those providers and held open until the providers stop
            // (design 0008, 3.6).
            let waiting: HashSet<String> = (deferred.iter())
                .map(|(p, alias, _)| instance_source(&p.source, alias.as_deref()))
                .filter_map(|i| pm.instance_key(&i).ok())
                .collect();
            let blocked = |(p, _, _): &(&crate::config::types::ProviderConfig, _, _)| {
                (super::ephemeral::providers_read(workspace, p).iter())
                    .filter_map(|s| pm.instance_key(s).ok())
                    .any(|k| waiting.contains(&k))
            };
            let (later, ready): (Vec<_>, Vec<_>) =
                std::mem::take(&mut deferred).into_iter().partition(blocked);
            if ready.is_empty() {
                let names: Vec<String> = (later.iter())
                    .map(|(p, alias, _)| match alias {
                        Some(a) => format!("provider[\"{}\"].{a}", p.name),
                        None => format!("provider[\"{}\"]", p.name),
                    })
                    .collect();
                anyhow::bail!(
                    "Cycle: {}: each provider configuration reads an ephemeral resource whose \
                     provider is configured from an ephemeral resource (or is that provider)",
                    names.join(", ")
                );
            }
            let blocks: Vec<_> = ready.iter().map(|(p, _, _)| *p).collect();
            let opened = (self.ephemerals).open_for_providers(pm, workspace, &blocks, &ctx);
            let mut ctx = ctx.clone();
            ctx.resource_states = opened.await?;
            let env = (*ctx.fn_env).clone();
            let ctx = ctx.with_fn_env(env);
            batch = Vec::new();
            for (provider, alias, index) in ready {
                let label = match alias {
                    Some(ref alias) => format!("{}.{}", provider.name, alias),
                    None => provider.name.clone(),
                };
                let invalid = || format!("provider \"{}\": invalid configuration", label);
                let at = ctx.clone().with_index(index.as_ref());
                let configured =
                    attributes_to_value(&provider.config, &at).with_context(invalid)?;
                super::eval::note_marked(&configured);
                let user_config = super::eval::to_json(&configured).with_context(invalid)?;
                let version =
                    (provider.version_constraint.clone()).unwrap_or_else(|| ">= 0.0.0".to_string());
                let instance = instance_source(&provider.source, alias.as_deref());
                let blocks = provider.block_paths.as_ref();
                batch.push((instance, version, label, user_config, blocks));
            }
            deferred = later;
        }
    }

    /// Stop all running providers (closing every ephemeral instance still open first).
    pub async fn shutdown(&self) -> Result<()> {
        // What provider configurations read is closed while their providers still run.
        let closed = self.ephemerals.close_all(&self.provider_manager).await;
        self.provider_manager.stop_all().await?;
        closed
    }
}

/// The old object of a create_before_destroy replacement, still to be destroyed (see
/// [`add_deposed`]).
#[derive(Clone)]
struct Deposed {
    provider_source: String,
    resource_type: String,
    old: serde_json::Value,
    private: Vec<u8>,
    config: serde_json::Value,
    marks: Vec<String>,
    // No destroy-time provisioners: OpenTofu 1.11.5 runs none for a deposed object.
}

/// The deposed objects journaled in the workspace (`TfState::deposed_ops`), as `Delete`
/// changes with their key in `deposed`.
async fn deposed_changes(
    backend: &dyn StateBackend,
    workspace_id: &str,
) -> Result<Vec<PlannedChange>> {
    use crate::state::models::DeposedObject;
    let ops = backend
        .list_pending_ops(workspace_id, crate::state::lock::process_holder())
        .await?;
    let mut out: Vec<PlannedChange> = ops
        .iter()
        .filter_map(|op| {
            let d = DeposedObject::of(op)?;
            Some(PlannedChange {
                address: op.address.clone(),
                action: ResourceAction::Delete,
                resource_type: d.resource_type.clone(),
                provider_source: configured_instance(crate::state::models::provider_instance(
                    &d.provider_source,
                )),
                prior_state: Some(d.attributes.clone()),
                prior_private: d.private_bytes(),
                deposed: Some(DeposedRef {
                    key: d.key.clone(),
                    op: op.id.clone(),
                    schema_version: d.schema_version,
                }),
                ..Default::default()
            })
        })
        .collect();
    out.sort_by_cached_key(|c| (c.address.clone(), c.deposed.as_ref().map(|d| d.key.clone())));
    Ok(out)
}

/// Destroy the plan's deposed objects (after the walk: their replacements and what uses them
/// are applied), each then removed from the journal. One result per object.
/// `executor` with each classified provider failure given its instance and run (design 0010,
/// M6.3): the provider manager knows neither.
fn locating(executor: NodeExecutor, run_id: Option<&str>) -> NodeExecutor {
    let run_id = run_id.map(String::from);
    Box::new(move |idx, node| {
        let address = node.address().to_string();
        let run_id = run_id.clone();
        let done = executor(idx, node);
        Box::pin(async move {
            let located = |e| crate::provider::failure::locate(e, &address, run_id.as_deref());
            done.await.map_err(located)
        })
    })
}

async fn destroy_deposed(
    pm: &ProviderManager,
    writer: &StateWriter,
    backend: &dyn StateBackend,
    deposed: &[PlannedChange],
) -> Vec<(String, std::result::Result<(), String>)> {
    let mut out = Vec::new();
    for d in deposed {
        let Some(deposed) = &d.deposed else {
            continue;
        };
        let label = format!("{} (deposed object {})", d.address, deposed.key);
        let done = async {
            let prior = d.prior_state.clone().unwrap_or(serde_json::Value::Null);
            let schema = pm
                .get_resource_schema(&d.provider_source, &d.resource_type)
                .await
                .ok()
                .flatten();
            let stored = StoredInstance {
                state: prior,
                private: d.prior_private.clone(),
                schema_version: deposed.schema_version,
                version: 0,
                fingerprint: 0,
                sensitive_attrs: Vec::new(),
                tainted: false,
                skip_destroy: false,
            };
            let (upgraded, _) = upgrade_stored(
                pm,
                &d.provider_source,
                &d.resource_type,
                &stored,
                schema.as_deref(),
            )
            .await
            .with_context(|| format!("{label}: upgrading state failed"))?;
            let current = match schema {
                Some(ref schema) => build_full_resource_config(&upgraded, schema),
                None => upgraded,
            };
            destroy_instance(
                pm,
                writer,
                &d.address,
                "replace-destroy",
                &d.provider_source,
                &d.resource_type,
                &current,
                &d.prior_private,
                &serde_json::Value::Null,
            )
            .await?;
            writer
                .commit(&d.address, RowWrite::Keep, "replace-destroy", None, None)
                .await?;
            (backend.remove_pending_op(&deposed.op, crate::state::lock::process_holder())).await?;
            anyhow::Ok(())
        }
        .await;
        match &done {
            Ok(()) => println!("{}: {}", label.bold(), "Destruction complete".green()),
            Err(e) => eprintln!("{}: {} {e:#}", label.bold(), "Destroy failed:".red()),
        }
        out.push((label, done.map_err(|e| format!("{e:#}"))));
    }
    out
}

/// How progress lines name an old object (Terraform: `<address> (deposed object <key>)`).
fn deposed_label(address: &str) -> String {
    format!("{address} (deposed object)")
}

/// Add a node for each create_before_destroy replacement in `plan` that destroys its old
/// object, as Terraform's deposed objects: after the replacement and every changed resource
/// or data source that depends on it, directly or not, and after those dependents' own old
/// objects. Returns the new nodes, with the address each one's object was replaced at.
fn add_deposed(
    graph: &mut resource_graph::ResourceGraph,
    node_map: &HashMap<String, NodeIndex>,
    plan: &PlanSummary,
) -> Result<HashMap<NodeIndex, String>> {
    use crate::dag::resource_graph::DependencyEdge::Implicit;
    let changed: HashSet<&str> = plan
        .changes
        .iter()
        .filter(|c| c.action != ResourceAction::NoOp)
        .map(|c| c.address.as_str())
        .collect();
    // What is below `x` and changed; with `stop`, not past a fan-out barrier (see
    // `resource_graph::add_fan`), given apart: what is below one is worked out once.
    let below_of = |graph: &resource_graph::ResourceGraph, x: NodeIndex, stop: bool| {
        let (mut below, mut fans, mut stack) = (HashSet::from([x]), Vec::new(), vec![x]);
        while let Some(n) = stack.pop() {
            for m in graph.neighbors_directed(n, petgraph::Direction::Outgoing) {
                if !below.insert(m) {
                    continue;
                }
                match stop && resource_graph::is_fan(graph, m) {
                    true => fans.push(m),
                    false => stack.push(m),
                }
            }
        }
        let below: Vec<NodeIndex> = (below.into_iter())
            .filter(|&d| d != x && changed.contains(graph[d].address()))
            .collect();
        (below, fans)
    };
    let mut old_of = HashMap::new();
    let mut fans: HashMap<NodeIndex, Vec<NodeIndex>> = HashMap::new();
    for c in &plan.changes {
        if c.action != ResourceAction::Replace || !c.create_before_destroy {
            continue;
        }
        let Some(&x) = node_map.get(&c.address) else {
            continue;
        };
        // Old-object nodes have no edges yet; `add_destroy_first` nodes reached through an orphan
        // are not in `changed` (what they lead to may be; a cycle is refused below).
        let (dependents, at) = below_of(graph, x, true);
        let mut via = Vec::new();
        for f in at {
            let of = fans.entry(f).or_insert_with(|| below_of(graph, f, false).0);
            if !of.is_empty() {
                via.push(f);
            }
        }
        let mut node = graph[x].clone();
        if let DagNode::Resource { address, .. } = &mut node {
            *address = deposed_label(address);
        }
        old_of.insert(x, (graph.add_node(node), dependents, via));
    }
    // A fan-out barrier's own node, after what is below it and their old objects, before the
    // old objects of what is above it: an edge from each of them to each of those.
    let mut waits = HashMap::new();
    for (&x, (dx, dependents, via)) in &old_of {
        graph.add_edge(x, *dx, Implicit);
        for d in dependents {
            graph.add_edge(*d, *dx, Implicit);
            if let Some((dd, ..)) = old_of.get(d) {
                graph.add_edge(*dd, *dx, Implicit);
            }
        }
        for f in via {
            let w = *waits.entry(*f).or_insert_with(|| {
                graph.add_node(DagNode::Barrier {
                    address: format!("{} (deposed)", graph[*f].address()),
                    module: graph[*f].module().to_string(),
                })
            });
            graph.add_edge(w, *dx, Implicit);
        }
    }
    for (f, w) in &waits {
        for d in &fans[f] {
            graph.add_edge(*d, *w, Implicit);
            if let Some((dd, ..)) = old_of.get(d) {
                graph.add_edge(*dd, *w, Implicit);
            }
        }
    }
    // Old-object nodes lead only to the old objects of what their objects depend on.
    anyhow::ensure!(
        !petgraph::algo::is_cyclic_directed(&*graph),
        "internal error: ordering create_before_destroy old objects made a cycle"
    );
    Ok(old_of
        .into_iter()
        .map(|(x, (dx, ..))| (dx, graph[x].address().to_string()))
        .collect())
}

/// Executor for the old-object nodes of [`add_deposed`] (`of`: their addresses): destroys
/// the old object the replacement registered in `deposed`, noting it in `destroyed`.
fn deposed_executor(
    pm: Arc<ProviderManager>,
    writer: StateWriter,
    of: Arc<HashMap<NodeIndex, String>>,
    deposed: Arc<std::sync::Mutex<HashMap<String, Deposed>>>,
    destroyed: Arc<std::sync::Mutex<HashSet<String>>>,
) -> NodeExecutor {
    Box::new(move |idx, _| {
        let (pm, writer, address) = (Arc::clone(&pm), writer.clone(), of[&idx].clone());
        let (deposed, destroyed) = (Arc::clone(&deposed), Arc::clone(&destroyed));
        Box::pin(async move {
            // None registered: no replacement was made, so the old object is still in state.
            let Some(d) = lock(&deposed).get(&address).cloned() else {
                return Ok(None);
            };
            destroy_instance(
                &pm,
                &writer,
                &address,
                "replace-destroy",
                &d.provider_source,
                &d.resource_type,
                &d.old,
                &d.private,
                &d.config,
            )
            .await?;
            lock(&destroyed).insert(address.clone());
            info!(address = %address, "Old resource destroyed");
            writer
                .commit(&address, RowWrite::Keep, "replace-destroy", None, None)
                .await?;
            Ok(None)
        })
    })
}

/// How progress lines name the destroy of a delete-then-create replacement split off by
/// [`add_destroy_first`] (OpenTofu's graph name for it).
fn destroy_first_label(address: &str) -> String {
    format!("{address} (destroy)")
}

/// As OpenTofu orders destroys: the old object of a delete-then-create replacement that
/// depends, directly or not, on other changed resources is destroyed by a node of its own,
/// before those are created, updated or replaced (and before their own such destroys), and
/// after the orphans that hold its id; the replacement then only creates. `random_pet.p`
/// replaced with `null_resource.n` using it: `n` destroyed, `p` destroyed, `p` created, `n`
/// created. Call after [`add_orphans`] (`orphans`: their addresses). Returns the new nodes,
/// with the address each one destroys.
fn add_destroy_first(
    graph: &mut resource_graph::ResourceGraph,
    node_map: &HashMap<String, NodeIndex>,
    plan: &PlanSummary,
    orphans: &HashSet<String>,
) -> Result<HashMap<NodeIndex, String>> {
    use crate::dag::resource_graph::DependencyEdge::Implicit;
    let changed: HashSet<&str> = (plan.changes.iter())
        .filter(|c| {
            matches!(
                c.action,
                ResourceAction::Create | ResourceAction::Update | ResourceAction::Replace
            )
        })
        .map(|c| c.address.as_str())
        .collect();
    // What `x` depends on through the configuration (not through orphans' inferred edges) and
    // is changed; with `stop`, not past a fan-out barrier (see `resource_graph::add_fan`),
    // given apart: what is above one is worked out once.
    let above_of = |graph: &resource_graph::ResourceGraph, x: NodeIndex, stop: bool| {
        use petgraph::visit::EdgeRef;
        let (mut above, mut fans, mut stack) = (HashSet::new(), Vec::new(), vec![x]);
        while let Some(n) = stack.pop() {
            for e in graph.edges_directed(n, petgraph::Direction::Incoming) {
                let m = e.source();
                if orphans.contains(graph[m].address()) || !above.insert(m) {
                    continue;
                }
                let fan = graph[m].is_barrier()
                    && *e.weight() != resource_graph::DependencyEdge::Ordering;
                match stop && fan {
                    true => fans.push(m),
                    false => stack.push(m),
                }
            }
        }
        let above: Vec<NodeIndex> = (above.into_iter())
            .filter(|&a| {
                matches!(graph[a], DagNode::Resource { .. }) && changed.contains(graph[a].address())
            })
            .collect();
        (above, fans)
    };
    let mut first = HashMap::new();
    let mut fans: HashMap<NodeIndex, Vec<NodeIndex>> = HashMap::new();
    for c in &plan.changes {
        let dbc = c.action == ResourceAction::Replace && !c.create_before_destroy;
        if !dbc || c.forget_prior || c.prior_state.is_none() {
            continue;
        }
        let Some(&x) = node_map.get(&c.address) else {
            continue;
        };
        let (above, at) = above_of(graph, x, true);
        let mut via = Vec::new();
        for f in at {
            let of = fans.entry(f).or_insert_with(|| above_of(graph, f, false).0);
            if !of.is_empty() {
                via.push(f);
            }
        }
        if above.is_empty() && via.is_empty() {
            continue;
        }
        let mut node = graph[x].clone();
        if let DagNode::Resource { address, .. } = &mut node {
            *address = destroy_first_label(address);
        }
        first.insert(x, (graph.add_node(node), above, via));
    }
    // A fan-out barrier's own node, after the destroys of what is below it, before what is
    // above it and their destroys: an edge from each of those to each of these.
    let mut destroys = HashMap::new();
    for (&x, (dx, above, via)) in &first {
        graph.add_edge(*dx, x, Implicit);
        for a in above {
            graph.add_edge(*dx, *a, Implicit);
            if let Some((da, ..)) = first.get(a) {
                graph.add_edge(*dx, *da, Implicit);
            }
        }
        for f in via {
            let q = *destroys.entry(*f).or_insert_with(|| {
                graph.add_node(DagNode::Barrier {
                    address: format!("{} (destroy)", graph[*f].address()),
                    module: graph[*f].module().to_string(),
                })
            });
            graph.add_edge(*dx, q, Implicit);
        }
    }
    for (f, q) in &destroys {
        for a in &fans[f] {
            graph.add_edge(*q, *a, Implicit);
            if let Some((da, ..)) = first.get(a) {
                graph.add_edge(*q, *da, Implicit);
            }
        }
    }
    // Once every node above has its edges, so a path checked here is complete.
    for (&x, (dx, ..)) in &first {
        // An orphan that holds its id goes before it (see `add_orphans`): so before its destroy.
        let before: Vec<NodeIndex> = (graph.neighbors_directed(x, petgraph::Direction::Incoming))
            .filter(|&o| orphans.contains(graph[o].address()))
            .collect();
        for o in before {
            if !petgraph::algo::has_path_connecting(&*graph, *dx, o, None) {
                graph.add_edge(o, *dx, Implicit);
            }
        }
    }
    anyhow::ensure!(
        !petgraph::algo::is_cyclic_directed(&*graph),
        "internal error: ordering the destroys of replacements made a cycle"
    );
    Ok(first
        .into_iter()
        .map(|(x, (dx, ..))| (dx, graph[x].address().to_string()))
        .collect())
}

/// Executor for the nodes of [`add_destroy_first`] (`of`: the addresses they destroy):
/// destroys the approved change's prior object and removes its row; its replacement then
/// only creates.
fn destroy_first_executor(
    pm: Arc<ProviderManager>,
    writer: StateWriter,
    of: Arc<HashMap<NodeIndex, String>>,
    approved: Arc<HashMap<String, PlannedChange>>,
    stored: Arc<HashMap<String, StoredInstance>>,
    // Destroy-time provisioners by address (see `destroy_provisioners`)
    prov: Arc<HashMap<String, DestroyProvisioners>>,
    // Types `self` for them
    scope: Arc<EvalScope>,
) -> NodeExecutor {
    Box::new(move |idx, node| {
        let (pm, writer, address) = (Arc::clone(&pm), writer.clone(), of[&idx].clone());
        let (approved, stored) = (Arc::clone(&approved), Arc::clone(&stored));
        let (prov, scope) = (Arc::clone(&prov), Arc::clone(&scope));
        Box::pin(async move {
            let DagNode::Resource {
                resource_type,
                provider_source,
                config,
                ..
            } = node
            else {
                return Ok(None);
            };
            // `add_destroy_first` made the node for an approved replacement of a stored object.
            let c = approved.get(&address);
            let (Some(c), Some(row)) = (c, stored.get(&address)) else {
                anyhow::bail!("internal error: {address}: no object to destroy first");
            };
            let Some(prior) = c.prior_state.as_ref() else {
                anyhow::bail!("internal error: {address}: no prior object to destroy first");
            };
            check_prevent_destroy(&address, &ResourceAction::Replace, &config.lifecycle)?;
            // The replacement's backstop scan (see the apply executor), before anything changes.
            for held in [&c.planned_state, &c.user_config].into_iter().flatten() {
                super::journal::assert_no_ephemeral_json(held).with_context(|| {
                    format!("{address}: refused before the provider was called")
                })?;
            }
            run_destroy_provisioners(prov.get(&address), &address, prior, row, &scope).await?;
            // No configuration, as OpenTofu destroys.
            destroy_instance(
                &pm,
                &writer,
                &address,
                "delete",
                &provider_source,
                &resource_type,
                prior,
                &c.prior_private,
                &serde_json::Value::Null,
            )
            .await
            .with_context(|| format!("{address}: destroying old object failed"))?;
            info!(address = %address, "Old resource destroyed");
            writer
                .commit(
                    &address,
                    RowWrite::Delete(row.version),
                    "replace-destroy",
                    None,
                    None,
                )
                .await?;
            Ok(None)
        })
    })
}

/// After the walk: an old object of [`add_deposed`] that was not destroyed (its destroy
/// failed, or was skipped because something using it was not applied or the run stopped) is
/// kept: recorded in history as `deposed` (its `replace-destroy` journal row makes the next
/// plan report it), and its node's result fails. Returns the addresses whose old object
/// was kept.
async fn keep_deposed(
    results: &mut Vec<NodeResult>,
    of: &HashMap<NodeIndex, String>,
    deposed: &HashMap<String, Deposed>,
    destroyed: &HashSet<String>,
    writer: &StateWriter,
) -> HashSet<String> {
    // None registered: no replacement was made, so the old object is still in state and
    // its node had nothing to do.
    results.retain(|r| {
        of.get(&r.node_index)
            .is_none_or(|a| deposed.contains_key(a))
    });
    let mut kept = HashSet::new();
    for r in results.iter_mut() {
        let Some(address) = of.get(&r.node_index) else {
            continue;
        };
        let Some(d) = deposed.get(address) else {
            continue;
        };
        let why = match &r.status {
            NodeStatus::Succeeded => continue,
            // Gone, but saving that failed: the run stops, and the errored file has it.
            NodeStatus::Failed(e) if destroyed.contains(address) => {
                r.status = NodeStatus::Failed(format!(
                    "{address}: the old object was destroyed, but saving that failed: {e}"
                ));
                continue;
            }
            NodeStatus::Failed(_) => "destroying it failed".to_string(),
            _ => "not everything using it was applied, or the run stopped".to_string(),
        };
        let mut message = format!(
            "{address}: the replacement was created and saved, but the old object was not \
             destroyed ({why}); it must be removed manually (its attributes are in resource \
             history as `deposed`, and the next plan lists it as a pending replace-destroy)"
        );
        let recorded = match history_attributes(&d.old, &d.marks) {
            Ok(attrs) => writer.record_deposed(address, &d.old, &attrs).await,
            Err(e) => Err(e),
        };
        if let Err(e) = recorded {
            message = format!("{message}\n{e:#}");
        }
        println!("{}: {} — {}", r.address.bold(), "Kept".yellow(), message);
        r.status = match &r.status {
            NodeStatus::Failed(e) => NodeStatus::Failed(format!("{message}\n{e}")),
            _ => NodeStatus::Failed(message),
        };
        kept.insert(address.clone());
    }
    kept
}

fn lock<T>(m: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The instances of each resource of `graph`, by base address.
fn bases_of(graph: &resource_graph::ResourceGraph) -> HashMap<String, Vec<String>> {
    let mut out: HashMap<String, Vec<String>> = HashMap::new();
    for n in graph.node_weights() {
        if matches!(n, DagNode::Resource { .. }) {
            let base = n.base_address().to_string();
            out.entry(base).or_default().push(n.address().to_string());
        }
    }
    out
}

/// The part of `v` at the reference steps `path` (`name`, `[0]`, `["k"]`).
fn json_at<'v>(v: &'v serde_json::Value, path: &[String]) -> Option<&'v serde_json::Value> {
    let mut at = v;
    for step in path {
        // A dynamic value (written with its type) is looked into as its value.
        if let Some((_, inner)) = crate::cty::json::wrapped_json(at) {
            at = inner;
        }
        at = match step.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            Some(i) => match i.parse::<usize>() {
                Ok(n) => at.get(n)?,
                Err(_) => at.get(serde_json::from_str::<String>(i).ok()?)?,
            },
            None => at.get(step)?,
        };
    }
    Some(at)
}

/// The managed resource instances whose pending change defers each data source's read to
/// apply (see [`resource_graph::data_waits`]).
fn data_deps(graph: &resource_graph::ResourceGraph) -> HashMap<NodeIndex, Arc<Vec<NodeIndex>>> {
    let mut deps = resource_graph::data_waits(graph);
    deps.extend(resource_graph::ephemeral_waits(graph));
    deps
}

/// A provider source by registry address, as the graph builder writes a child's own
/// configuration (`registry.terraform.io/hashicorp/aws`).
pub(crate) fn provider_fqn(source: &str) -> String {
    let s = source.to_ascii_lowercase();
    match s.matches('/').count() {
        1 => format!("registry.terraform.io/{s}"),
        _ => s,
    }
}

/// The `version_constraint` plan JSON gives the provider `fqn` in the module `ws`: its
/// `required_providers` constraints there, as OpenTofu's `VersionConstraintsString` writes them
/// (versions padded with zeros, `~> 6.0` kept to two parts, duplicates dropped, sorted by
/// version). `None` without one.
fn json_version_constraint(ws: &WorkspaceConfig, fqn: &str) -> Option<String> {
    // (version numbers, prerelease, operator rank, text): sorted as OpenTofu sorts them.
    type Part = (Vec<u64>, (bool, String), usize, String);
    let mut parts: Vec<Part> = Vec::new();
    let required = (ws.terraform_settings.iter())
        .flat_map(|t| t.required_providers.values())
        .filter(|r| provider_fqn(&r.source) == fqn)
        .filter_map(|r| r.version.clone());
    // A provider block's legacy `version` counts too (`ProviderRequirementsShallow`).
    let blocks = (ws.providers.iter())
        .filter(|p| provider_fqn(&p.source) == fqn)
        .filter_map(|p| p.version_constraint.clone());
    let written: Vec<String> = required
        .chain(blocks)
        .flat_map(|v| {
            v.split(',')
                .map(|c| c.trim().to_string())
                .collect::<Vec<_>>()
        })
        .filter(|c| !c.is_empty())
        .collect();
    for c in written {
        let op_len = (c.find(|ch: char| ch.is_ascii_digit() || ch == 'v')).unwrap_or(c.len());
        let (op, version) = (
            c[..op_len].trim(),
            c[op_len..].trim().trim_start_matches('v'),
        );
        let (core, rest) = match version.find(['-', '+']) {
            Some(i) => version.split_at(i),
            None => (version, ""),
        };
        let mut nums: Vec<u64> = core.split('.').map(|n| n.parse().unwrap_or(0)).collect();
        let minor_only = op == "~>" && nums.len() <= 2;
        nums.resize(3, 0);
        let shown = if minor_only { 2 } else { 3 };
        let text = (nums[..shown].iter().map(u64::to_string))
            .collect::<Vec<_>>()
            .join(".");
        // `versionSelectionsBoundaryPriority`: the patch-only and the minor-only `~>` differ.
        let rank = match (op, minor_only) {
            (">", _) => 0,
            (">=", _) => 1,
            ("" | "=", _) => 2,
            ("~>", false) => 3,
            ("~>", true) => 4,
            ("<=", _) => 5,
            ("<", _) => 6,
            _ => 7,
        };
        let op = match op {
            "" | "=" => String::new(),
            o => format!("{o} "),
        };
        // A prerelease comes before its release.
        let pre = rest
            .strip_prefix('-')
            .unwrap_or("")
            .split('+')
            .next()
            .unwrap_or("");
        let part = (
            nums,
            (pre.is_empty(), pre.to_string()),
            rank,
            format!("{op}{text}{rest}"),
        );
        if !parts.iter().any(|p| p.3 == part.3) {
            parts.push(part);
        }
    }
    parts.sort();
    let out: Vec<String> = parts.into_iter().map(|p| p.3).collect();
    (!out.is_empty()).then(|| out.join(", "))
}

/// The version constraint of the provider `source` from every module's
/// `required_providers` (joined, as each module's must hold), `>= 0.0.0` without one.
pub(crate) fn version_constraint(workspace: &WorkspaceConfig, source: &str) -> String {
    let want = provider_fqn(source);
    let mut found: Vec<String> = Vec::new();
    for (_, ws) in config_tree(workspace) {
        let required = ws
            .terraform_settings
            .iter()
            .flat_map(|tf| tf.required_providers.values());
        for r in required.filter(|r| provider_fqn(&r.source) == want) {
            if let Some(v) = r.version.as_ref().filter(|v| !found.contains(v)) {
                found.push(v.clone());
            }
        }
    }
    match found.is_empty() {
        true => ">= 0.0.0".to_string(),
        false => found.join(", "),
    }
}

/// Refuses what the built-in `terraform` provider does not run (design 0002, 4.4): any type
/// but the `terraform_data` resource and the `terraform_remote_state` data source.
pub fn refuse_builtin_unsupported(workspace: &WorkspaceConfig) -> Result<()> {
    let provider_map = build_provider_map(workspace);
    let providers = resource_graph::ModuleProviders::new(workspace, &provider_map)?;
    for (path, ws) in config_tree(workspace) {
        let all = (ws.resources.iter().map(|r| ("", r))).chain(
            ws.data_sources
                .iter()
                .chain(scoped(ws))
                .map(|r| ("data.", r)),
        );
        for (mode, r) in all {
            let source = match path.as_str() {
                "" => resource_graph::resolve_provider_source(r, &provider_map),
                p => providers.resolve(p, r)?,
            };
            if !super::builtin_provider::is_builtin(&source) {
                continue;
            }
            let at = match path.as_str() {
                "" => String::new(),
                p => format!("{p}."),
            };
            match (mode, r.resource_type.as_str()) {
                ("", "terraform_data") | ("data.", "terraform_remote_state") => {}
                _ => anyhow::bail!(
                    "{at}{mode}{}.{}: The provider terraform.io/builtin/terraform does not support {} type \"{}\"",
                    r.resource_type,
                    r.name,
                    if mode.is_empty() { "resource" } else { "data source" },
                    r.resource_type
                ),
            }
        }
    }
    Ok(())
}

// ─── moved and removed blocks ───────────────────────────────────────────────

/// One end of a `moved` or `removed` block, relative to the declaring module.
#[derive(Debug, Clone, PartialEq)]
enum Endpoint {
    /// A managed resource (`key: None`) or one instance of it.
    Resource(crate::config::address::Address),
    /// A module call (its last step without a key) or module instance.
    Module(crate::config::address::ModuleInstance),
}

impl Endpoint {
    fn parse(s: &str) -> Result<Self> {
        use crate::config::address::{Address, ModuleInstance};
        match Address::parse(s) {
            Ok(a) => Ok(Endpoint::Resource(a)),
            Err(_) => Ok(Endpoint::Module(ModuleInstance::parse(s)?)),
        }
    }
}

/// A `moved` block, by the module path (no instance keys) that declares it.
struct MoveStatement {
    path: String,
    from: Endpoint,
    to: Endpoint,
    from_text: String,
    to_text: String,
    /// Both ends from the root (the declaring module's path, no keys, then the end as
    /// written, normalized): two statements in different modules can name one address.
    abs_from: String,
    abs_to: String,
}

impl Endpoint {
    /// This end of a statement declared in the module path `path`, from the root.
    fn absolute(&self, path: &str) -> String {
        let text = match self {
            Endpoint::Resource(a) => a.to_string(),
            Endpoint::Module(m) => m.to_string(),
        };
        match path {
            "" => text,
            p => format!("{p}.{text}"),
        }
    }
}

/// An object `moved` blocks moved to another resource type, through the destination
/// provider's MoveResourceState: apply writes it at its new address in place of the old row.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MovedObject {
    pub state: serde_json::Value,
    #[serde(default)]
    pub private: Vec<u8>,
    pub schema_version: Option<i32>,
    pub provider_source: String,
}

/// The instance `address` relative to its first module steps that are an instance of the
/// module path `path`: (that module instance, the rest of the address), or `None` when the
/// address is not in such a module.
fn split_at_path(
    path: &str,
    address: &crate::config::address::Address,
) -> Option<(
    crate::config::address::ModuleInstance,
    crate::config::address::Address,
)> {
    use crate::config::address::ModuleInstance;
    let names: Vec<&str> = match path {
        "" => Vec::new(),
        p => p.split('.').filter(|s| *s != "module").collect(),
    };
    let m = address.module_instance();
    if m.0.len() < names.len() || (m.0.iter().zip(&names)).any(|((n, _), want)| n != want) {
        return None;
    }
    let prefix = ModuleInstance(m.0[..names.len()].to_vec());
    let rest = ModuleInstance(m.0[names.len()..].to_vec());
    let mut rel = address.clone();
    rel.module = rest.to_string();
    Some((prefix, rel))
}

/// `rel` (relative to the module instance `prefix`) as an absolute address.
fn join_at(
    prefix: &crate::config::address::ModuleInstance,
    mut rel: crate::config::address::Address,
) -> String {
    let mut steps = prefix.0.clone();
    steps.extend(rel.module_instance().0);
    rel.module = crate::config::address::ModuleInstance(steps).to_string();
    rel.to_string()
}

/// Where the statement `from` -> `to` puts the object at `rel` (relative to the declaring
/// module's instance), as OpenTofu's `MoveEndpointInModule.MoveDestination`: `None` when
/// `from` does not match it. Keys not named are kept; a module call without a key on both
/// sides moves every instance.
fn move_destination(
    from: &Endpoint,
    to: &Endpoint,
    rel: &crate::config::address::Address,
) -> Option<crate::config::address::Address> {
    use crate::config::address::{Address, Mode, ModuleInstance};
    match (from, to) {
        (Endpoint::Resource(f), Endpoint::Resource(t)) => {
            let same = rel.mode == Mode::Managed
                && rel.module == f.module
                && rel.type_ == f.type_
                && rel.name == f.name;
            let key = match (&f.key, &t.key) {
                (None, None) => Some(rel.key.clone()),
                (f_key, t_key) => (rel.key == *f_key).then(|| t_key.clone()),
            }?;
            same.then(|| Address {
                module: t.module.clone(),
                mode: Mode::Managed,
                type_: t.type_.clone(),
                name: t.name.clone(),
                key,
            })
        }
        (Endpoint::Module(f), Endpoint::Module(t)) => {
            let m = rel.module_instance();
            if m.0.len() < f.0.len() || f.0.is_empty() {
                return None;
            }
            let last = f.0.len() - 1;
            let whole_call = f.0[last].1.is_none() && t.0.last().is_some_and(|s| s.1.is_none());
            let matches =
                (f.0.iter().zip(&m.0).enumerate()).all(|(i, ((fname, fkey), (mname, mkey)))| {
                    fname == mname && (fkey == mkey || (i == last && whole_call))
                });
            if !matches {
                return None;
            }
            let mut steps = t.0.clone();
            if whole_call {
                if let Some(s) = steps.last_mut() {
                    s.1 = m.0[last].1.clone();
                }
            }
            steps.extend(m.0[f.0.len()..].iter().cloned());
            Some(Address {
                module: ModuleInstance(steps).to_string(),
                ..rel.clone()
            })
        }
        _ => None,
    }
}

/// Whether the configuration still declares what `from` (of a statement declared in the
/// module path `path`) names, whatever its instances: a resource (both ends without a key), a
/// module call (both ends without a key), or the instance without a key of a call without
/// `count` or `for_each`. Instance endpoints are checked against the graph's instances.
fn still_declared(workspace: &WorkspaceConfig, path: &str, from: &Endpoint, to: &Endpoint) -> bool {
    // The module the steps lead to, when each names the instance without a key of a call
    // without `count` or `for_each` (that instance exists whatever the graph holds); `None`
    // otherwise, and the graph's instances decide.
    let at = |steps: &[(String, Option<crate::config::address::Key>)]| {
        let mut ws = module_config(workspace, path)?;
        for (n, key) in steps {
            let call = ws.modules.iter().find(|m| &m.name == n)?;
            if key.is_some() || call.count.is_some() || call.for_each.is_some() {
                return None;
            }
            // `enabled` may make no instance: the graph decides.
            if call.enabled.is_some() {
                return None;
            }
            ws = call.child.as_deref()?;
        }
        Some(ws)
    };
    match from {
        // With a keyed `to` (`x` to `x[0]`) both ends are instances (addrs.UnifyMoveEndpoints):
        // the instance without a key, which only the graph can show still exists.
        Endpoint::Resource(f)
            if f.key.is_none() && matches!(to, Endpoint::Resource(t) if t.key.is_none()) =>
        {
            at(&f.module_instance().0).is_some_and(|ws| {
                ws.resources
                    .iter()
                    .any(|r| r.resource_type == f.type_ && r.name == f.name)
            })
        }
        Endpoint::Module(f) => {
            let Some(((name, key), caller)) = f.0.split_last() else {
                return false;
            };
            let Some(call) = at(caller).and_then(|ws| ws.modules.iter().find(|m| &m.name == name))
            else {
                return false;
            };
            let to_call =
                matches!(to, Endpoint::Module(t) if t.0.last().is_some_and(|s| s.1.is_none()));
            let single = call.count.is_none() && call.for_each.is_none() && call.enabled.is_none();
            key.is_none() && (to_call || single)
        }
        Endpoint::Resource(_) => false,
    }
}

/// OpenTofu's "Moved object still exists", naming what `from` is: an instance when either end
/// has a key (addrs.UnifyMoveEndpoints), else the whole resource or module call.
fn still_exists(st: &MoveStatement) -> anyhow::Error {
    let keyed =
        |m: &crate::config::address::ModuleInstance| m.0.last().is_some_and(|s| s.1.is_some());
    let (noun, short) = match (&st.from, &st.to) {
        (Endpoint::Resource(f), Endpoint::Resource(t)) if f.key.is_some() || t.key.is_some() => {
            ("resource instance", "instance")
        }
        (Endpoint::Module(f), Endpoint::Module(t)) if keyed(f) || keyed(t) => {
            ("module instance", "instance")
        }
        (Endpoint::Module(_), _) => ("module call", "call"),
        (Endpoint::Resource(_), _) => ("resource", "resource"),
    };
    anyhow::anyhow!(
        "Moved object still exists: This statement declares a move from {}, but that {noun} is still declared. Change your configuration so that this {short} will be declared as {} instead.",
        st.from_text,
        st.to_text
    )
}

/// Every `moved` block of the tree, checked as OpenTofu checks them: both ends of one kind,
/// no two moving to one address.
fn move_statements(workspace: &WorkspaceConfig) -> Result<Vec<MoveStatement>> {
    let mut out: Vec<MoveStatement> = Vec::new();
    for (path, ws) in config_tree(workspace) {
        let at = |a: &str| match path.as_str() {
            "" => a.to_string(),
            p => format!("{p}.{a}"),
        };
        for m in &ws.moved {
            let (from, to) = (Endpoint::parse(&m.from)?, Endpoint::parse(&m.to)?);
            let kinds_match = matches!(
                (&from, &to),
                (Endpoint::Resource(_), Endpoint::Resource(_))
                    | (Endpoint::Module(_), Endpoint::Module(_))
            );
            if !kinds_match {
                anyhow::bail!(
                    "{}: Invalid \"moved\" addresses: The \"from\" and \"to\" addresses must either both refer to resources or both refer to modules.",
                    at(&m.from)
                );
            }
            let (abs_from, abs_to) = (from.absolute(&path), to.absolute(&path));
            if let Some(other) = out.iter().find(|o| o.abs_to == abs_to) {
                anyhow::bail!(
                    "Ambiguous move statements: A statement declared that {} moved to {}, but this statement instead declares that {} moved there. Each resource can have moved from only one source resource.",
                    other.abs_from,
                    abs_to,
                    abs_from
                );
            }
            out.push(MoveStatement {
                path: path.clone(),
                from,
                to,
                from_text: m.from.clone(),
                to_text: m.to.clone(),
                abs_from,
                abs_to,
            });
        }
    }
    // A statement moving to where another moves from goes first, so chains collapse.
    let mut ordered: Vec<MoveStatement> = Vec::new();
    while !out.is_empty() {
        let next = (0..out.len())
            .find(|&i| {
                !out.iter()
                    .enumerate()
                    .any(|(j, o)| j != i && o.abs_to == out[i].abs_from)
            })
            .context(
                "Cyclic dependency in move statements: moved blocks move objects in a cycle",
            )?;
        ordered.push(out.remove(next));
    }
    Ok(ordered)
}

/// The rows `moved` blocks move (design 0002, 4.4): each statement, in order, moves the
/// stored objects its `from` matches in every instance of its module to `to` (in memory, as
/// [`implied_moves`] does). A `from` still configured is an error, a `to` already in state is
/// skipped with a warning, and a move to another resource type goes through the destination
/// provider's MoveResourceState when the object is in state. Returns the moves (new address
/// -> stored address) and the objects moved across types.
async fn explicit_moves(
    pm: &ProviderManager,
    workspace: &WorkspaceConfig,
    graph: &resource_graph::ResourceGraph,
    nodes: &HashMap<String, NodeIndex>,
    rows: &mut [crate::state::models::ResourceState],
    // A round before plan's (design 0005): no warnings, and a move to another type whose
    // destination is not expanded yet is left out instead of refused.
    quiet: bool,
) -> Result<(HashMap<String, String>, HashMap<String, MovedObject>)> {
    use crate::config::address::Address;
    let statements = move_statements(workspace)?;
    let mut moves: HashMap<String, String> = HashMap::new();
    let mut objects: HashMap<String, MovedObject> = HashMap::new();
    if statements.is_empty() {
        return Ok((moves, objects));
    }
    // A `from` the configuration still declares (in its configuration, or an instance the
    // graph has).
    for st in &statements {
        if still_declared(workspace, &st.path, &st.from, &st.to) {
            return Err(still_exists(st));
        }
        for n in graph.node_weights() {
            let Ok(a) = Address::parse(n.address()) else {
                continue;
            };
            let Some((_, rel)) = split_at_path(&st.path, &a) else {
                continue;
            };
            if move_destination(&st.from, &st.to, &rel).is_some() {
                return Err(still_exists(st));
            }
        }
    }
    let mut warnings = Vec::new();
    for st in &statements {
        for i in 0..rows.len() {
            let Ok(a) = Address::parse(&rows[i].address) else {
                continue;
            };
            let Some((prefix, rel)) = split_at_path(&st.path, &a) else {
                continue;
            };
            let Some(dest) = move_destination(&st.from, &st.to, &rel) else {
                continue;
            };
            let to = join_at(&prefix, dest);
            if rows.iter().any(|r| r.address == to) {
                warnings.push(format!("  - {} could not move to {to}", rows[i].address));
                continue;
            }
            let to_address = Address::parse(&to)?;
            let row = &mut rows[i];
            let original = moves
                .remove(&row.address)
                .unwrap_or_else(|| row.address.clone());
            if to_address.type_ != row.resource_type {
                let Some(DagNode::Resource {
                    provider_source, ..
                }) = nodes.get(&to).map(|&n| &graph[n])
                else {
                    // A round before every expansion is known (design 0005) leaves it for plan.
                    if quiet {
                        if original != row.address {
                            moves.insert(row.address.clone(), original);
                        }
                        continue;
                    }
                    anyhow::bail!(
                        "{to}: moving {} to another resource type needs {to} in the configuration",
                        row.address
                    );
                };
                let source = provider_fqn(
                    crate::provider::manager::split_instance(
                        &crate::state::models::provider_instance(&row.provider_source),
                    )
                    .0,
                );
                let stored = StoredInstance::from_row(row)?;
                let (state, private) = pm
                    .move_resource_state(
                        provider_source,
                        &source,
                        &row.resource_type,
                        i64::from(row.schema_version.unwrap_or(0)),
                        &stored.state,
                        &row.private,
                        &to_address.type_,
                    )
                    .await
                    .with_context(|| format!("{to}: moving {} failed", row.address))?;
                let schema = pm
                    .get_resource_schema(provider_source, &to_address.type_)
                    .await;
                let schema_version = schema.ok().flatten().as_deref().and_then(schema_version_of);
                row.attributes_json = serde_json::to_string(&state)?;
                row.private = private.clone();
                row.schema_version = schema_version;
                row.provider_source = provider_source.clone();
                row.resource_type = to_address.type_.clone();
                objects.insert(
                    to.clone(),
                    MovedObject {
                        state,
                        private,
                        schema_version,
                        provider_source: provider_source.clone(),
                    },
                );
            }
            row.address = to.clone();
            row.module_path = to_address.module.clone();
            row.resource_name = to_address.name.clone();
            row.index_key = to_address.key.as_ref().map(|k| k.stored());
            if original != to {
                moves.insert(to, original);
            }
        }
    }
    if !warnings.is_empty() && !quiet {
        eprintln!(
            "\n{} Unresolved resource instance address changes: some moves did not succeed due to existing objects already at the intended addresses:\n{}\nThese objects are planned as they are; resolve the conflicts with `oxid state` commands, then plan again.\n",
            "Warning:".yellow().bold(),
            warnings.join("\n")
        );
    }
    Ok((moves, objects))
}

/// The planned change of a stored object no longer configured (`state`: as shown): a delete.
fn orphan_change(
    row: &crate::state::models::ResourceState,
    stored: &StoredInstance,
    state: serde_json::Value,
) -> PlannedChange {
    PlannedChange {
        address: row.address.clone(),
        action: ResourceAction::Delete,
        resource_type: row.resource_type.clone(),
        provider_source: String::new(),
        planned_state: None,
        prior_state: Some(state),
        user_config: None,
        requires_replace: vec![],
        planned_private: vec![],
        prior_private: stored.private.clone(),
        deposed: None,
        upgraded_schema_version: None,
        schema_version: None,
        index: row.index_key.as_ref().map(|k| match k.parse::<u64>() {
            Ok(n) => serde_json::Value::from(n),
            Err(_) => serde_json::Value::String(k.trim_matches('"').to_string()),
        }),
        sensitive_attrs: Vec::new(),
        new_sensitive: Vec::new(),
        schema_sensitive: Vec::new(),
        blocks: BTreeMap::new(),
        write_only: Vec::new(),
        missing_marks: Vec::new(),
        resave_marks: Vec::new(),
        prior_version: Some(stored.version),
        prior_fingerprint: Some(stored.fingerprint),
        moved_from: None,
        moved_object: None,
        create_before_destroy: false,
        forget_prior: false,
        save_skip_destroy: None,
        save_provider: None,
        action_reason: None,
        importing: None,
        refreshed: false,
        refreshed_gone: false,
        gone: None,
        drifted: None,
        ephemeral_paths: Vec::new(),
    }
}

/// `change` (its prior state the stored object) as a refresh-only plan has it: a no-op whose
/// planned state is the object read now (`current`, with its private data; `None`: gone),
/// `refreshed` when that differs from the stored one, which apply then saves.
fn mark_refreshed(
    change: &mut PlannedChange,
    current: Option<serde_json::Value>,
    private: Vec<u8>,
) {
    change.action = ResourceAction::NoOp;
    change.action_reason = None;
    change.refreshed_gone = current.is_none();
    change.refreshed = current.as_ref() != change.prior_state.as_ref();
    // Saved with the refreshed object, not as an upgrade of the stored one.
    if change.refreshed {
        change.upgraded_schema_version = None;
    }
    change.planned_state = current;
    change.planned_private = private;
}

/// OpenTofu's reason for deleting (or forgetting) the stored object at `address` that the
/// configuration no longer has; `instances`: every module instance the graph expanded.
fn delete_reason(
    workspace: &WorkspaceConfig,
    instances: &HashMap<String, Arc<EvalScope>>,
    address: &str,
) -> &'static str {
    use crate::config::address::{Address, Key, Mode};
    let Ok(a) = Address::parse(address) else {
        return "delete_because_no_resource_config";
    };
    let path: Vec<String> = (a.module_instance().0.iter())
        .map(|(name, _)| format!("module.{name}"))
        .collect();
    let declared = module_config(workspace, &path.join(".")).and_then(|ws| {
        let all = match a.mode {
            Mode::Managed => &ws.resources,
            Mode::Data => &ws.data_sources,
        };
        all.iter()
            .find(|r| r.resource_type == a.type_ && r.name == a.name)
    });
    let Some(r) = declared else {
        return "delete_because_no_resource_config";
    };
    if !instances.contains_key(&a.module) {
        return "delete_because_no_module";
    }
    if a.key.is_none() && r.lifecycle.enabled.is_some() {
        return "delete_because_enabled_false";
    }
    match (&a.key, r.count.is_some(), r.for_each.is_some()) {
        (Some(Key::Int(_)), true, _) => "delete_because_count_index",
        (Some(Key::Str(_)), _, true) => "delete_because_each_key",
        _ => "delete_because_wrong_repetition",
    }
}

/// Refuses a targeted plan that leaves out an end of a move (`moved` blocks and implied
/// moves), as OpenTofu does ("Moved resource instances excluded by targeting"), naming the
/// resources to add as targets.
fn refuse_untargeted_moves(moves: &HashMap<String, String>, targets: &[String]) -> Result<()> {
    let selected = |a: &str| targets.iter().any(|t| target_selects(t, a));
    let base = |a: &str| {
        crate::config::address::Address::parse(a)
            .map(|a| a.base())
            .unwrap_or_else(|_| a.to_string())
    };
    let mut missing: Vec<String> = (moves.iter())
        .filter(|(to, from)| !selected(to) || !selected(from))
        .flat_map(|(to, from)| [base(from), base(to)])
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    missing.sort();
    missing.dedup();
    let options: Vec<String> = missing
        .iter()
        .map(|m| format!("  -target=\"{m}\""))
        .collect();
    anyhow::bail!(
        "Moved resource instances excluded by targeting: Resource instances in your current state have moved to new addresses in the latest configuration. Oxid must include those resource instances while planning in order to ensure a correct result, but your -target=... options do not fully cover all of those resource instances.\n\nTo create a valid plan, either remove your -target=... options altogether or add the following additional target options:\n{}",
        options.join("\n")
    )
}

/// Warns when a delete and a create of the same resource type, name and key differ only in
/// module path (design 0002, 4.4), or in the same module only by `count` index and the same
/// `for_each` key (`x[0]` and `x["0"]`: `count` replaced by `for_each`, or a row imported by an
/// oxid before 0.5, which stored numeric `for_each` keys unquoted): likely a move written
/// without a `moved` block.
fn warn_possible_moves(changes: &[PlannedChange]) {
    use crate::config::address::{Address, Key};
    // A count index as the for_each key of the same digits.
    let as_text = |k: &Option<Key>| match k {
        Some(Key::Int(n)) => Some(Key::Str(n.to_string())),
        k => k.clone(),
    };
    let key = |a: &Address| (a.mode, a.type_.clone(), a.name.clone(), as_text(&a.key));
    let mut creates: HashMap<_, Vec<Address>> = HashMap::new();
    for a in (changes.iter())
        .filter(|c| c.action == ResourceAction::Create)
        .filter_map(|c| Address::parse(&c.address).ok())
    {
        creates.entry(key(&a)).or_default().push(a);
    }
    for c in changes
        .iter()
        .filter(|c| c.action == ResourceAction::Delete)
    {
        let Ok(gone) = Address::parse(&c.address) else {
            continue;
        };
        let same = creates.get(&key(&gone)).into_iter().flatten();
        for new in same.filter(|n| n.module != gone.module || n.key != gone.key) {
            eprintln!(
                "\n{} possible move: {gone} is destroyed and {new} created; add a moved block, or run `oxid state mv {gone} {new}`, to keep the object.",
                "Warning:".yellow().bold()
            );
        }
    }
}

/// Refuses deleting a row stored as `x[N]` when `x["N"]` is configured and the row was imported
/// (its first history entry is an import), unless a `-target` is exactly its address: oxid before 0.5 imported
/// numeric `for_each` keys unquoted, so it may be that very object, which OpenTofu would not
/// delete. A row oxid created with `count` is deleted, as OpenTofu deletes it.
async fn refuse_imported_numeric_keys(
    backend: &dyn StateBackend,
    workspace_id: &str,
    graph: &resource_graph::ResourceGraph,
    orphans: &[&crate::state::models::ResourceState],
    targets: &[String],
) -> Result<()> {
    use crate::config::address::{Address, Key};
    let configured: HashSet<&str> = graph.node_weights().map(|n| n.address()).collect();
    for row in orphans {
        let Ok(mut a) = Address::parse(&row.address) else {
            continue;
        };
        let Some(Key::Int(n)) = a.key else {
            continue;
        };
        a.key = Some(Key::Str(n.to_string()));
        let keyed = a.to_string();
        if !configured.contains(keyed.as_str()) || targets.contains(&row.address) {
            continue;
        }
        let history = backend
            .get_resource_history(workspace_id, &row.address, usize::MAX >> 1)
            .await?;
        let first = history
            .iter()
            .min_by(|a, b| a.captured_at.cmp(&b.captured_at));
        if first.is_some_and(|h| h.action == "import") {
            anyhow::bail!(
                "{old} was imported and {keyed} is configured: oxid before 0.5 imported numeric for_each keys unquoted, so it may be the same object, and it is not deleted. Add a moved block (from = {old}, to = {keyed}) or run `oxid state mv '{old}' '{keyed}'` to keep it, or delete it on purpose with a targeted apply (`-target='{old}'`).",
                old = row.address
            );
        }
    }
    Ok(())
}

/// Refuses deleting a root row that may be one an earlier oxid collapsed (design 0002, 7):
/// imported (its first history entry is an import), of the type and name of a resource in a
/// configured module, unless a `-target` is exactly its address (`-target=x` selects `x[0]` too,
/// which would delete such rows unseen). `moved` and `removed` blocks have been
/// applied already, so a row they cover is not among `orphans`.
async fn refuse_collapsed_rows(
    backend: &dyn StateBackend,
    workspace_id: &str,
    workspace: &WorkspaceConfig,
    orphans: &[&crate::state::models::ResourceState],
    targets: &[String],
) -> Result<()> {
    let in_modules: HashSet<(&str, &str)> = config_tree(workspace)
        .into_iter()
        .skip(1)
        .flat_map(|(_, ws)| ws.resources.iter())
        .map(|r| (r.resource_type.as_str(), r.name.as_str()))
        .collect();
    for row in orphans.iter().filter(|r| r.module_path.is_empty()) {
        if !in_modules.contains(&(row.resource_type.as_str(), row.resource_name.as_str())) {
            continue;
        }
        if targets.contains(&row.address) {
            continue;
        }
        let history = backend
            .get_resource_history(workspace_id, &row.address, usize::MAX >> 1)
            .await?;
        let first = history
            .iter()
            .min_by(|a, b| a.captured_at.cmp(&b.captured_at));
        if first.is_some_and(|h| h.action == "import") {
            anyhow::bail!(
                "{a} was imported at a root address and has the type and name of a resource in a module this configuration calls: it may be a row an earlier oxid collapsed from a module (design 0002, section 7), so it is not deleted. Add a `moved` block to the module's address, remove it from state with `oxid state rm '{a}'`, or delete it on purpose with a targeted destroy (`-target='{a}'`).",
                a = row.address
            );
        }
    }
    Ok(())
}

/// A `removed` block, by the module path that declares it.
struct RemoveStatement {
    path: String,
    from: Endpoint,
    from_text: String,
    destroy: Option<bool>,
}

/// OpenTofu's reasons for forgetting an object of a resource with `lifecycle { destroy = false }`
/// in its configuration, or in state only (its configuration gone).
const FORGOT_IN_CONFIG: &str = "forgot_because_lifecycle_destroy_in_config";
const FORGOT_IN_STATE: &str = "forgot_because_lifecycle_destroy_in_state";

/// The resources whose block says `destroy = false`, as `module.a.type.name` (no keys).
fn configured_skip_destroy(workspace: &WorkspaceConfig) -> HashSet<String> {
    let mut out = HashSet::new();
    for (path, ws) in config_tree(workspace) {
        for r in ws.resources.iter().filter(|r| r.lifecycle.skip_destroy) {
            let base = format!("{}.{}", r.resource_type, r.name);
            out.insert(match path.as_str() {
                "" => base,
                p => format!("{p}.{base}"),
            });
        }
    }
    out
}

/// `address` as [`configured_skip_destroy`] names its resource.
fn config_resource_of(address: &str) -> Option<String> {
    let a = crate::config::address::Address::parse(address).ok()?;
    let base = format!("{}.{}", a.type_, a.name);
    Some(
        match super::eval::config_path(&a.module_instance()).as_str() {
            "" => base,
            p => format!("{p}.{base}"),
        },
    )
}

/// The stored objects forgotten when they would be destroyed (design 0002, 4.4), with
/// OpenTofu's reason when it is `lifecycle { destroy = false }`: those a `removed` block without
/// `destroy = true` matches, in every instance of its module, and those whose resource says
/// `destroy = false` in the configuration or did when last applied (OpenTofu 1.12's
/// `skip_destroy`), unless a `removed` block with `destroy = true` matches them. A `from` still
/// configured is an error; one without a `lifecycle` block forgets, with OpenTofu's warning.
fn forgotten_rows(
    workspace: &WorkspaceConfig,
    graph: &resource_graph::ResourceGraph,
    rows: &[crate::state::models::ResourceState],
) -> Result<HashMap<String, Option<&'static str>>> {
    let mut statements = Vec::new();
    for (path, ws) in config_tree(workspace) {
        for r in &ws.removed {
            statements.push(RemoveStatement {
                path: path.clone(),
                from: Endpoint::parse(&r.from)?,
                from_text: r.from.clone(),
                destroy: r.destroy,
            });
        }
    }
    let matches =
        |st: &RemoveStatement, address: &str| removed_matches(&st.path, &st.from, address);
    let mut out = HashMap::new();
    // Matched by a `removed` block with `destroy = true`: the latest intent, destroyed.
    let mut destroyed = HashSet::new();
    for st in &statements {
        let declared = still_declared(workspace, &st.path, &st.from, &st.from);
        if declared || graph.node_weights().any(|n| matches(st, n.address())) {
            let what = match st.from {
                Endpoint::Resource(_) => "resource",
                Endpoint::Module(_) => "module",
            };
            anyhow::bail!(
                "Removed {what} block still exists: This statement declares a removal of the {what} {}, but this {what} block still exists in the configuration. Please remove the {what} block.",
                st.from_text
            );
        }
        if st.destroy.is_none() {
            eprintln!(
                "\n{} Missing lifecycle from the removed block: It is recommended for each 'removed' block configured to have also the 'lifecycle' block defined (removed {{ from = {} }}). By not specifying if the resource should be destroyed or not, could lead to unwanted behavior.",
                "Warning:".yellow().bold(),
                st.from_text
            );
        }
        for r in rows.iter().filter(|r| r.resource_mode != "data") {
            if matches(st, &r.address) {
                match st.destroy {
                    Some(true) => destroyed.insert(r.address.as_str()),
                    _ => out.insert(r.address.clone(), None).is_none(),
                };
            }
        }
    }
    let skip = configured_skip_destroy(workspace);
    for r in rows.iter().filter(|r| r.resource_mode != "data") {
        let configured = config_resource_of(&r.address).is_some_and(|c| skip.contains(&c));
        let why = match configured {
            true => FORGOT_IN_CONFIG,
            false if r.skip_destroy && !destroyed.contains(r.address.as_str()) => FORGOT_IN_STATE,
            false => continue,
        };
        out.insert(r.address.clone(), Some(why));
    }
    Ok(out)
}

/// Whether the `removed` block `from`, declared in the module path `path`, names the stored
/// object at `address`.
fn removed_matches(path: &str, from: &Endpoint, address: &str) -> bool {
    let Ok(a) = crate::config::address::Address::parse(address) else {
        return false;
    };
    let Some((_, rel)) = split_at_path(path, &a) else {
        return false;
    };
    // Every instance, as OpenTofu's `TargetContains`: a step without a key matches any key
    // (`from` names no instance keys).
    let steps_match = |from: &crate::config::address::ModuleInstance| {
        let m = rel.module_instance();
        m.0.len() >= from.0.len()
            && (from.0.iter().zip(&m.0))
                .all(|((f, fk), (n, k))| f == n && (fk.is_none() || fk == k))
    };
    match from {
        Endpoint::Resource(f) => {
            rel.mode == crate::config::address::Mode::Managed
                && rel.type_ == f.type_
                && rel.name == f.name
                && (f.key.is_none() || rel.key == f.key)
                && rel.module_instance().0.len() == f.module_instance().0.len()
                && steps_match(&f.module_instance())
        }
        Endpoint::Module(f) => steps_match(f),
    }
}

// ─── Module tree ────────────────────────────────────────────────────────────

/// Every module of the configuration tree with its path without instance keys
/// (`module.a.module.b`), the root (`""`) first.
pub fn config_tree(workspace: &WorkspaceConfig) -> Vec<(String, &WorkspaceConfig)> {
    let mut out = vec![(String::new(), workspace)];
    let mut i = 0;
    while i < out.len() {
        let (path, ws) = (out[i].0.clone(), out[i].1);
        for m in &ws.modules {
            if let Some(child) = m.child.as_deref() {
                let p = match path.as_str() {
                    "" => format!("module.{}", m.name),
                    p => format!("{p}.module.{}", m.name),
                };
                out.push((p, child));
            }
        }
        i += 1;
    }
    out
}

/// The module of the tree at the path `path` (module calls by name, no instance keys).
pub fn module_config<'w>(
    workspace: &'w WorkspaceConfig,
    path: &str,
) -> Option<&'w WorkspaceConfig> {
    config_tree(workspace)
        .into_iter()
        .find(|(p, _)| p == path)
        .map(|(_, ws)| ws)
}

/// The scope of every module instance of a graph (design 0002, 4.4), made from the run's root
/// scope (its types, secrets and phase) and the instances the graph builder expanded.
pub struct NodeScopes {
    by_module: HashMap<String, Arc<EvalScope>>,
}

impl NodeScopes {
    /// `root`: the run's root scope; `built`: [`resource_graph::BuiltGraph::scopes`].
    pub fn new(mut root: EvalScope, built: &HashMap<String, Arc<EvalScope>>) -> Self {
        if let Some(r) = built.get("") {
            root.expanded = r.expanded.clone();
        }
        let mut by_module = HashMap::new();
        by_module.insert(String::new(), Arc::new(root));
        let mut children: Vec<&Arc<EvalScope>> =
            built.values().filter(|s| !s.module.is_empty()).collect();
        // Callers first: an instance's path is longer than its caller's.
        children.sort_by_key(|s| s.module.len());
        for s in children {
            let caller = s.caller().map(|c| c.module.clone()).unwrap_or_default();
            let Some(caller) = by_module.get(&caller).cloned() else {
                continue;
            };
            by_module.insert(s.module.clone(), Arc::new(s.called_by(caller)));
        }
        Self { by_module }
    }

    pub fn root(&self) -> &Arc<EvalScope> {
        &self.by_module[""]
    }

    /// The scope of the module instance `module` (the root's for one not expanded: an
    /// orphan's, whose configuration is empty).
    pub fn get(&self, module: &str) -> &Arc<EvalScope> {
        self.by_module.get(module).unwrap_or_else(|| self.root())
    }

    /// The context of `node`: its module instance's scope (with `each.value` of its module
    /// instances evaluated again where it was not known, see [`EvalScope::refreshed`]) and
    /// its instance (see [`EvalContext::with_instance`]).
    pub fn context(
        &self,
        var_values: &HashMap<String, Value>,
        states: &Arc<DashMap<String, Value>>,
        node: &DagNode,
    ) -> EvalContext {
        let base = EvalContext::with_states(var_values.clone(), Arc::clone(states));
        let scope = self.get(node.module()).refreshed(&base);
        let ctx = base.with_scope(scope);
        match node {
            DagNode::Resource { config, index, .. } => {
                ctx.with_node_instance(config, "", index.as_ref())
            }
            DagNode::DataSource { config, index, .. } => {
                ctx.with_node_instance(config, "data.", index.as_ref())
            }
            DagNode::Ephemeral { config, index, .. } => {
                ctx.with_node_instance(config, "ephemeral.", index.as_ref())
            }
            DagNode::Output { .. } | DagNode::Barrier { .. } | DagNode::Check { .. } => ctx,
        }
    }
}

/// What [`ResourceEngine::expanded_graph`] made: the graph to plan, and what it read and
/// planned to expand it (design 0005).
struct Expanded {
    built: resource_graph::BuiltGraph,
    /// Every data source read and managed resource planned on the way, by address (their
    /// values are in the run's states), reused by the plan's walk.
    pre_planned: HashMap<String, PlannedChange>,
    /// The managed resources' changes the expansions read (`PlanSummary::expansion_values`).
    values: Vec<PlannedChange>,
    /// The stored address of the prior object each managed resource was planned from, where
    /// a move brought it.
    moved_from: HashMap<String, String>,
}

/// Plans one DAG node at a time for the walker; shared by all plan tasks.
struct NodePlanner {
    pm: Arc<ProviderManager>,
    var_defaults: HashMap<String, Value>,
    scopes: Arc<NodeScopes>,
    /// Prior states, then planned states as nodes finish (read by dependents).
    resource_states: Arc<DashMap<String, Value>>,
    /// Data sources read and managed resources planned already to expand a `count` /
    /// `for_each` (their values are in `resource_states`): planned as then.
    pre_read: HashMap<String, PlannedChange>,
    /// Stored states, as loaded at the start of the plan.
    prior_states: HashMap<String, StoredInstance>,
    refresh: bool,
    destroy: bool,
    /// `-refresh-only`: managed objects are only read, never planned.
    refresh_only: bool,
    /// `-replace`: replaced if they have an object.
    replace: HashSet<String>,
    /// The `import` blocks' targets (see [`plan_imports`]).
    imports: HashMap<String, PlanImport>,
    /// What the destroy forgets instead (planned apart, as `Forget`).
    forgotten: HashSet<String>,
    targets: Option<std::collections::HashSet<NodeIndex>>,
    /// What each data source depends on (explicitly or by reference).
    data_deps: HashMap<NodeIndex, Arc<Vec<NodeIndex>>>,
    /// The graph's nodes by address, and resources' instances by base address (for
    /// `replace_triggered_by`).
    nodes: HashMap<String, NodeIndex>,
    bases: HashMap<String, Vec<String>>,
    changes: std::sync::Mutex<HashMap<NodeIndex, PlannedChange>>,
    errors: std::sync::Mutex<HashMap<NodeIndex, anyhow::Error>>,
    /// The `check` blocks' results, as their nodes finish.
    checks: std::sync::Mutex<Vec<CheckResult>>,
    /// Where ephemeral instances are opened (also by the walks that expand the graph).
    ephemerals: Arc<super::ephemeral::EphemeralHandles>,
}

impl NodePlanner {
    async fn run(&self, idx: NodeIndex, node: DagNode) -> Result<Option<serde_json::Value>> {
        let skip = self.targets.as_ref().is_some_and(|t| !t.contains(&idx))
            || self.forgotten.contains(node.address());
        if let Some(change) = self.pre_read.get(node.address()) {
            // A managed resource planned to expand is left out like any node not targeted.
            if !skip || change.action == ResourceAction::Read {
                lock(&self.changes).insert(idx, change.clone());
            }
            return Ok(None);
        }
        // Every node still plans after a failure (plan is read-only), so the error reported
        // first in dependency order does not depend on timing.
        if skip {
            return Ok(None);
        }
        // A data source depending on pending changes is read during apply, as in OpenTofu
        // (dependencies plan first, so their changes are in). A data source read during
        // apply is not one: what depends on it waits only for values it needs (unknown).
        let pending = self.data_deps.get(&idx).is_some_and(|deps| {
            let changes = lock(&self.changes);
            deps.iter()
                .filter_map(|d| changes.get(d))
                .any(|c| !matches!(c.action, ResourceAction::NoOp | ResourceAction::Read))
        });
        match self.plan_node(&node, pending).await {
            Ok(change) => {
                if let Some(change) = change {
                    lock(&self.changes).insert(idx, change);
                }
                Ok(None)
            }
            Err(e) => {
                let e = crate::provider::failure::locate(e, node.address(), None);
                let msg = format!("{:#}", e);
                lock(&self.errors).insert(idx, e);
                Err(anyhow::anyhow!(msg))
            }
        }
    }

    /// The context of `node` (see [`NodeScopes::context`]).
    fn instance_ctx(&self, node: &DagNode) -> EvalContext {
        self.scopes
            .context(&self.var_defaults, &self.resource_states, node)
    }

    /// Whether a reference in `node`'s `lifecycle.replace_triggered_by` names a change
    /// planned already (its dependencies plan first), as OpenTofu decides it: a resource
    /// instance (or any instance of a whole resource) planned to be created, updated or
    /// replaced; an attribute of one whose value changes or is not known yet.
    fn replace_triggered(&self, node: &DagNode, ctx: &EvalContext) -> Result<bool> {
        let DagNode::Resource {
            address, config, ..
        } = node
        else {
            return Ok(false);
        };
        let invalid = || {
            anyhow::anyhow!(
                "{address}: Invalid replace_triggered_by expression: only references to managed \
                 resources, their instances and attributes are allowed"
            )
        };
        for expr in &config.lifecycle.replace_triggered_by {
            let crate::config::types::Expression::Reference(parts) = expr else {
                return Err(invalid());
            };
            if parts.len() < 2 || parts[0] == "data" || parts[1].starts_with('[') {
                return Err(invalid());
            }
            let base = match node.module() {
                "" => format!("{}.{}", parts[0], parts[1]),
                m => format!("{m}.{}.{}", parts[0], parts[1]),
            };
            let (instances, path) = match parts.get(2).filter(|p| p.starts_with('[')) {
                Some(index) => {
                    let inner = &index[1..index.len() - 1];
                    let key = crate::hcl::parser::parse_expression_str(inner)
                        .and_then(|e| super::eval::eval_expression(&e, ctx))
                        .with_context(|| format!("{address}: in replace_triggered_by"))?;
                    let one = super::eval::instance_address(&base, &key)?;
                    (vec![one], &parts[3..])
                }
                None => (
                    self.bases.get(&base).cloned().unwrap_or_default(),
                    &parts[2..],
                ),
            };
            let changes = lock(&self.changes);
            for instance in &instances {
                let Some(c) = self.nodes.get(instance).and_then(|i| changes.get(i)) else {
                    continue;
                };
                let triggered = match path.is_empty() {
                    true => matches!(
                        c.action,
                        ResourceAction::Create | ResourceAction::Update | ResourceAction::Replace
                    ),
                    false => {
                        // Inside a dynamic value, with its type (cty's `Equals`).
                        let at = |v: &Option<serde_json::Value>| {
                            v.as_ref().and_then(|v| typed_part(v, path))
                        };
                        let after = at(&c.planned_state);
                        // A value stored plain by an earlier version equals it with its type.
                        let same = match (at(&c.prior_state), &after) {
                            (Some(a), Some(b)) => same_values(&a, b),
                            (a, b) => a.as_ref() == b.as_ref(),
                        };
                        after.as_ref().is_some_and(contains_unknown) || !same
                    }
                };
                if triggered {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// The root scope, whose types read any instance's state (see [`EvalScope::state_value`]).
    fn scope(&self) -> &Arc<EvalScope> {
        self.scopes.root()
    }

    /// `pending`: a data source's dependencies have changes pending.
    async fn plan_node(&self, node: &DagNode, pending: bool) -> Result<Option<PlannedChange>> {
        let pm = &self.pm;
        let resource_states = &self.resource_states;
        match node {
            DagNode::Resource {
                address,
                resource_type,
                provider_source,
                config,
                index,
                ..
            } => {
                if self.refresh_only {
                    return self.refresh_only_node(node).await;
                }
                let eval_ctx = self.instance_ctx(node);
                let lc = &config.lifecycle;
                // Preconditions before the resource is planned, as in OpenTofu; one not known
                // yet is checked at apply.
                if !self.destroy {
                    let kind = format!("{address}: Resource precondition failed");
                    super::eval::check_conditions(&lc.preconditions, &eval_ctx, &kind, false)?;
                }

                // Build the proposed config as JSON; what it marks marks the planned state.
                let configured = attributes_to_value(&config.attributes, &eval_ctx)
                    .with_context(|| format!("{}: invalid configuration", address))?;
                // Its marked values mask provider text and log lines.
                super::eval::note_marked(&configured);
                let user_config = super::eval::to_json(&configured)
                    .with_context(|| format!("{}: invalid configuration", address))?;
                let configured_marks = sensitive_marks(&configured);

                // Pad configs and states with all schema attributes (cty msgpack needs every key)
                let schema = pm
                    .get_resource_schema(provider_source, resource_type)
                    .await
                    .ok()
                    .flatten();
                let block = schema.as_deref().and_then(|s| s.get("block"));
                let ephemeral_paths = check_ephemeral(address, &configured, block)?;
                if let Some(ref s) = schema {
                    check_config_against_schema(address, &user_config, &config.block_paths, s)?;
                    check_ignore_changes(address, &config.lifecycle.ignore_changes, s)?;
                }
                let pad = |v: &serde_json::Value| match schema {
                    Some(ref s) => build_full_resource_config(v, s),
                    None => v.clone(),
                };
                let config_json = decode_for(
                    pm,
                    provider_source,
                    resource_type,
                    false,
                    (&user_config, Some(&configured)),
                    written_blocks(config),
                )
                .await
                .with_context(|| format!("{address}: invalid configuration"))?;
                let stored = self.prior_states.get(address);
                let mut prior_private = stored.map(|s| s.private.clone()).unwrap_or_default();
                let mut upgraded_schema_version = None;
                let mut stored_current = None;
                let prior_state_padded = match stored {
                    Some(stored) => {
                        let (state, upgraded) = upgrade_stored(
                            pm,
                            provider_source,
                            resource_type,
                            stored,
                            schema.as_deref(),
                        )
                        .await
                        .with_context(|| format!("{}: upgrading state failed", address))?;
                        upgraded_schema_version = upgraded;
                        let padded = pad(&state);
                        stored_current = Some(state);
                        Some(padded)
                    }
                    None => None,
                };

                // Refresh: call ReadResource to get actual cloud state (a destroy plan
                // refreshed it already). Plan never writes state.
                let mut gone = None;
                let mut drifted = None;
                let prior_state = match prior_state_padded {
                    Some(padded) if self.refresh && !self.destroy => {
                        let masked = stored
                            .map(|s| s.sensitive_attrs.clone())
                            .unwrap_or_default();
                        let read = refresh_object(
                            pm,
                            address,
                            provider_source,
                            resource_type,
                            (&padded, Some(&padded)),
                            &prior_private,
                            &masked,
                        )
                        .await?;
                        prior_private = read.private;
                        match read.new_state {
                            Some(refreshed) => {
                                // Changed outside oxid (or by another resource): apply saves
                                // it if nothing else changes it, as Terraform saves refreshes.
                                // shortcut: new private data alone is not saved; compare it
                                // too if a provider relies on it.
                                if padded != refreshed {
                                    drifted = Some(padded.clone());
                                }
                                if stored_current.as_ref() != Some(&refreshed) {
                                    upgraded_schema_version = upgraded_schema_version
                                        .or(stored.and_then(|s| s.schema_version))
                                        .or(schema.as_deref().and_then(schema_version_of));
                                }
                                let marks = &stored.map(|s| s.sensitive_attrs.clone());
                                let typed = self.scope().state_value(
                                    address,
                                    &refreshed,
                                    marks.as_deref().unwrap_or_default(),
                                );
                                resource_states.insert(address.clone(), typed);
                                Some(refreshed)
                            }
                            None => {
                                // Gone outside oxid: plan a create; apply's create
                                // path overwrites the stale state row.
                                info!(address = %address, "Resource no longer exists, planning create");
                                resource_states.remove(address);
                                gone = Some(padded);
                                None
                            }
                        }
                    }
                    Some(padded) => {
                        // --refresh=false (or refreshed already): the prior state as loaded
                        let marks = stored.map(|s| s.sensitive_attrs.as_slice());
                        let typed =
                            self.scope()
                                .state_value(address, &padded, marks.unwrap_or_default());
                        resource_states.insert(address.clone(), typed);
                        Some(padded)
                    }
                    None => None,
                };

                // An `import` block's target not in state: planned from the object imported
                // (the read is its refresh). With a row, the block is ignored.
                let mut importing = None;
                let prior_state = match self.imports.get(address) {
                    Some(import) if stored.is_none() && !self.destroy => {
                        let root = EvalContext::with_states(
                            self.var_defaults.clone(),
                            Arc::clone(resource_states),
                        )
                        .with_scope(Arc::clone(self.scope()));
                        let id = import.id(&root)?;
                        let (object, private) = import_object(
                            pm,
                            address,
                            provider_source,
                            resource_type,
                            &id,
                            schema.as_deref(),
                        )
                        .await?;
                        prior_private = private;
                        upgraded_schema_version = schema.as_deref().and_then(schema_version_of);
                        let typed = self.scope().state_value(address, &object, &[]);
                        resource_states.insert(address.clone(), typed);
                        importing = Some(Importing { id });
                        Some(object)
                    }
                    _ => prior_state,
                };

                // In destroy mode, propose null (delete) for resources that exist;
                // skip resources that don't exist in state.
                if self.destroy && prior_state.is_none() {
                    return Ok(None);
                }
                // The ignored parts of the configuration are the prior object's, in what is
                // sent as the configuration too (a replacement keeps them), as in OpenTofu.
                let config_json = match prior_state {
                    Some(ref prior) => ignored_config(&config_json, prior, &lc.ignore_changes),
                    None => config_json,
                };
                let proposed_new = if self.destroy {
                    None
                } else {
                    Some(match prior_state {
                        Some(ref prior) => proposed_state(
                            schema.as_deref(),
                            prior,
                            &config_json,
                            &config.lifecycle.ignore_changes,
                        ),
                        None => config_json.clone(),
                    })
                };

                let mut plan_result = pm
                    .plan_resource(
                        provider_source,
                        resource_type,
                        prior_state.as_ref(),
                        proposed_new.as_ref(),
                        &config_json,
                        &prior_private,
                    )
                    .await
                    .with_context(|| format!("{}: provider failed to plan the change", address))?;
                plan_result.requires_replace = replace_paths(
                    prior_state.as_ref(),
                    plan_result.planned_state.as_ref(),
                    &plan_result.requires_replace,
                );

                let action = if self.destroy {
                    ResourceAction::Delete
                } else {
                    determine_action(
                        prior_state.as_ref(),
                        plan_result.planned_state.as_ref(),
                        &plan_result.requires_replace,
                    )
                };
                // A tainted object (a create that failed part way) is replaced, as in OpenTofu,
                // and so is one whose `replace_triggered_by` names a change.
                // The reason as OpenTofu gives it when several hold: tainted, then triggered.
                let (action, action_reason) = match action {
                    ResourceAction::NoOp | ResourceAction::Update | ResourceAction::Replace
                        if stored.is_some_and(|s| s.tainted) =>
                    {
                        (ResourceAction::Replace, Some("replace_because_tainted"))
                    }
                    ResourceAction::NoOp | ResourceAction::Update | ResourceAction::Replace
                        if !self.destroy && self.replace_triggered(node, &eval_ctx)? =>
                    {
                        (ResourceAction::Replace, Some("replace_by_triggers"))
                    }
                    // `-replace` (an object to replace: not a create).
                    ResourceAction::NoOp | ResourceAction::Update | ResourceAction::Replace
                        if self.replace.contains(address) =>
                    {
                        (ResourceAction::Replace, Some("replace_by_request"))
                    }
                    ResourceAction::Replace => (
                        ResourceAction::Replace,
                        Some("replace_because_cannot_update"),
                    ),
                    a => (a, None),
                };
                // Provider validation (ValidateResourceConfig), as Terraform runs before
                // planning, but only for resources that change: on an unchanged one it costs
                // ~15% of a 1000-resource no-op plan, and that config was valid when applied.
                if matches!(
                    action,
                    ResourceAction::Create | ResourceAction::Update | ResourceAction::Replace
                ) {
                    pm.validate_resource_config(provider_source, resource_type, &config_json)
                        .await
                        .with_context(|| format!("{}: invalid configuration", address))?;
                }
                check_prevent_destroy(address, &action, &config.lifecycle)?;
                // `destroy = false`: the old object is forgotten, not destroyed (OpenTofu 1.12).
                let forget_prior = action == ResourceAction::Replace && lc.skip_destroy;

                // A replacement is a new object: plan it as a create so computed
                // attributes (e.g. id) are unknown, not the old object's values.
                if action == ResourceAction::Replace {
                    plan_result.planned_state = pm
                        .plan_resource(
                            provider_source,
                            resource_type,
                            None,
                            Some(&config_json),
                            &config_json,
                            &[],
                        )
                        .await
                        .with_context(|| {
                            format!("{}: provider failed to plan the replacement", address)
                        })?
                        .planned_state;
                }

                // The marks of the planned object besides its schema's (design 0003, 7.1).
                let kept =
                    stored.filter(|_| prior_state.is_some() && action != ResourceAction::Replace);
                let ignore = &config.lifecycle.ignore_changes;
                let own_marks = own_marks(&configured_marks, kept, ignore);
                // Dependents planned later see this resource's planned values
                if !self.destroy {
                    if let Some(ref planned) = plan_result.planned_state {
                        let mut marks = own_marks.clone();
                        if let Some(k) = kept {
                            marks.extend(kept_parts(&k.sensitive_attrs, &k.state, ignore));
                        }
                        let typed = self.scope().state_value(address, planned, &marks);
                        resource_states.insert(address.clone(), typed.clone());
                        // Its marked values mask provider text and log lines.
                        super::eval::note_marked(&typed);
                        // Postconditions on the planned object (`self`); one not known yet
                        // is checked at apply.
                        let kind = format!("{address}: Resource postcondition failed");
                        let ctx = eval_ctx.clone().with_self(typed);
                        super::eval::check_conditions(&lc.postconditions, &ctx, &kind, false)?;
                    }
                }

                let create_before_destroy = action == ResourceAction::Replace
                    && config.lifecycle.create_before_destroy
                    && !forget_prior;
                Ok(Some(PlannedChange {
                    address: address.clone(),
                    action,
                    resource_type: resource_type.clone(),
                    provider_source: provider_source.clone(),
                    planned_state: plan_result.planned_state,
                    prior_state,
                    user_config: Some(user_config),
                    requires_replace: plan_result.requires_replace,
                    planned_private: plan_result.planned_private,
                    prior_private,
                    deposed: None,
                    upgraded_schema_version,
                    schema_version: None,
                    index: resource_index_to_json(index.as_ref()),
                    sensitive_attrs: Vec::new(),
                    // Its own marks, which `plan` completes with the schema's.
                    new_sensitive: own_marks,
                    schema_sensitive: Vec::new(),
                    blocks: BTreeMap::new(),
                    write_only: Vec::new(),
                    missing_marks: Vec::new(),
                    resave_marks: Vec::new(),
                    prior_version: stored.map(|s| s.version),
                    prior_fingerprint: stored.map(|s| s.fingerprint),
                    moved_from: None,
                    moved_object: None,
                    create_before_destroy,
                    forget_prior,
                    // Saved by apply when unchanged (a change saves it with the new object).
                    // An import's new row takes it too.
                    save_skip_destroy: stored
                        .filter(|s| s.skip_destroy != lc.skip_destroy)
                        .map(|_| lc.skip_destroy)
                        .or(importing.as_ref().map(|_| lc.skip_destroy)),
                    save_provider: None,
                    action_reason: action_reason.map(String::from),
                    importing,
                    refreshed: false,
                    refreshed_gone: false,
                    gone,
                    drifted,
                    ephemeral_paths,
                }))
            }
            DagNode::DataSource {
                address,
                resource_type,
                provider_source,
                config,
                index,
                scoped_check,
                ..
            } => {
                // A `check` block's: read now for its assertions and again at apply; an error
                // reading it is a warning (a refresh-only plan counts no such read, see `plan`).
                let scoped = scoped_check.is_some() && !self.destroy;
                let read_change = |planned_state, user_config, own_marks| PlannedChange {
                    address: address.clone(),
                    action: ResourceAction::Read,
                    resource_type: resource_type.clone(),
                    provider_source: provider_source.clone(),
                    planned_state,
                    prior_state: None,
                    user_config,
                    requires_replace: vec![],
                    planned_private: vec![],
                    prior_private: vec![],
                    deposed: None,
                    upgraded_schema_version: None,
                    schema_version: None,
                    index: resource_index_to_json(index.as_ref()),
                    sensitive_attrs: Vec::new(),
                    new_sensitive: own_marks,
                    schema_sensitive: Vec::new(),
                    blocks: BTreeMap::new(),
                    write_only: Vec::new(),
                    missing_marks: Vec::new(),
                    resave_marks: Vec::new(),
                    prior_version: None,
                    prior_fingerprint: None,
                    moved_from: None,
                    moved_object: None,
                    create_before_destroy: false,
                    forget_prior: false,
                    save_skip_destroy: None,
                    save_provider: None,
                    action_reason: None,
                    importing: None,
                    refreshed: false,
                    refreshed_gone: false,
                    gone: None,
                    drifted: None,
                    ephemeral_paths: Vec::new(),
                };

                // A plan with `-refresh=false` reads them too, as OpenTofu does (#199); a
                // destroy plan with it reads none (OpenTofu's SkipRefresh), using cached state.
                if self.destroy && !self.refresh {
                    let cached = self.prior_states.get(address).map(|c| c.state.clone());
                    return Ok(match cached {
                        Some(cached) => {
                            println!("{}: {}", address, "Using cached state".dimmed());
                            let marks = self.prior_states.get(address);
                            let marks = marks.map(|c| c.sensitive_attrs.clone());
                            Some(read_change(Some(cached), None, marks.unwrap_or_default()))
                        }
                        None => None,
                    });
                }
                let data_ctx = self.instance_ctx(node);
                let lc = &config.lifecycle;
                if !self.destroy {
                    let kind = format!("{address}: Resource precondition failed");
                    super::eval::check_conditions(&lc.preconditions, &data_ctx, &kind, false)?;
                }
                let configured = attributes_to_value(&config.attributes, &data_ctx)
                    .with_context(|| format!("{}: invalid configuration", address))?;
                super::eval::note_marked(&configured);
                check_ephemeral(address, &configured, None)?;
                let user_config = super::eval::to_json(&configured)
                    .with_context(|| format!("{}: invalid configuration", address))?;
                let configured_marks = sensitive_marks(&configured);
                let schema = pm
                    .get_data_source_schema(provider_source, resource_type)
                    .await
                    .ok()
                    .flatten();
                if let Some(ref s) = schema {
                    check_config_against_schema(address, &user_config, &config.block_paths, s)?;
                }

                // Config depends on values known only after apply, or on changes not made
                // yet: read during apply
                let deferred = match contains_unknown(&user_config) {
                    true => Some((
                        "config depends on unknown values",
                        "read_because_config_unknown",
                    )),
                    false if pending && !self.destroy => Some((
                        "depends on a resource with changes pending",
                        "read_because_dependency_pending",
                    )),
                    false => None,
                };
                if let Some((why, reason)) = deferred {
                    println!(
                        "{}: {}",
                        address,
                        format!("Will be read during apply ({why})").dimmed(),
                    );
                    // Read at apply: unknown, but for what its configuration gives, which keeps
                    // its marks (OpenTofu's `PlannedUnknownObject`).
                    let base = super::eval::type_key(address);
                    let planned = planned_data_object(
                        self.scope().unplanned(&base),
                        &configured,
                        schema.as_deref(),
                    );
                    // Shown as that object, every attribute of the schema, as OpenTofu does.
                    let shown = super::eval::to_json(&planned)
                        .ok()
                        .filter(|p| p.is_object())
                        .unwrap_or(user_config);
                    resource_states.insert(address.clone(), planned);
                    let mut change = read_change(None, Some(shown), configured_marks);
                    change.action_reason = Some(reason.to_string());
                    return Ok(Some(change));
                }

                println!("{}: {}", address, "Reading...".cyan());

                // The configuration decoded against the schema
                let config_json = decode_for(
                    pm,
                    provider_source,
                    resource_type,
                    true,
                    (&user_config, Some(&configured)),
                    written_blocks(config),
                )
                .await
                .with_context(|| format!("{address}: invalid configuration"))?;

                let read_start = std::time::Instant::now();
                // Once nothing but the read can fail, so every start has an end.
                crate::output::json_ui::read_start(address);
                let read = pm
                    .read_data_source_at(
                        provider_source,
                        resource_type,
                        &config_json,
                        Some(address),
                    )
                    .await
                    .with_context(|| format!("{}: reading data source failed", address));
                let (data_state, read_marks) = match read {
                    Ok(r) => {
                        crate::output::json_ui::apply_done(address, Ok(Some(&r.0)));
                        r
                    }
                    Err(e) if scoped => {
                        // Read at apply, unknown until then; its check is not evaluated. Only
                        // a warning, so the UI's read ends without an error.
                        crate::output::json_ui::apply_done(address, Ok(None));
                        warn_check_read(address, &e);
                        let base = super::eval::type_key(address);
                        let planned = planned_data_object(
                            self.scope().unplanned(&base),
                            &configured,
                            schema.as_deref(),
                        );
                        let shown = super::eval::to_json(&planned)
                            .ok()
                            .filter(|p| p.is_object())
                            .unwrap_or(user_config);
                        resource_states.insert(address.clone(), planned);
                        let mut change = read_change(None, Some(shown), configured_marks);
                        change.action_reason = Some(READ_BECAUSE_CHECK_NESTED.into());
                        return Ok(Some(change));
                    }
                    Err(e) => {
                        // The error itself fails the plan, reported once.
                        crate::output::json_ui::apply_done(address, Err(""));
                        return Err(e);
                    }
                };
                let mut configured_marks = configured_marks;
                configured_marks.extend(read_marks);
                let id_str = data_state
                    .get("id")
                    .and_then(|v| v.as_str())
                    .map(|id| format!(" [id={}]", id))
                    .unwrap_or_default();
                println!(
                    "{}: {} after {}s{}",
                    address,
                    "Read complete".green(),
                    read_start.elapsed().as_secs(),
                    id_str,
                );
                let typed = self
                    .scope()
                    .state_value(address, &data_state, &configured_marks);
                super::eval::note_marked(&typed);
                resource_states.insert(address.clone(), typed.clone());
                let kind = format!("{address}: Resource postcondition failed");
                let ctx = data_ctx.with_self(typed);
                super::eval::check_conditions(&lc.postconditions, &ctx, &kind, false)?;
                let mut change = read_change(Some(data_state), Some(user_config), configured_marks);
                if scoped {
                    change.action_reason = Some(READ_BECAUSE_CHECK_NESTED.into());
                }
                Ok(Some(change))
            }
            DagNode::Check { address, check, .. } => {
                if self.destroy {
                    return Ok(None);
                }
                // Not evaluated when its scoped data source could not be read (a warning).
                if let Some(d) = &check.data {
                    let data = match node.module() {
                        "" => format!("data.{}.{}", d.resource_type, d.name),
                        m => format!("{m}.data.{}.{}", d.resource_type, d.name),
                    };
                    let failed = (self.nodes.get(&data))
                        .and_then(|i| lock(&self.changes).get(i).cloned())
                        .is_some_and(|c| {
                            c.planned_state.is_none()
                                && c.action_reason.as_deref() == Some(READ_BECAUSE_CHECK_NESTED)
                        });
                    if failed {
                        return Ok(None);
                    }
                }
                let result = check_result(address, check, &self.instance_ctx(node));
                lock(&self.checks).push(result);
                Ok(None)
            }
            DagNode::Output { .. } | DagNode::Barrier { .. } => Ok(None),
            DagNode::Ephemeral { .. } if self.destroy => Ok(None),
            // As OpenTofu: not opened while what it depends on has changes pending (unknown
            // until apply, which opens it).
            DagNode::Ephemeral { address, .. } if pending => {
                let unknown = Value::unknown(crate::cty::Type::Dynamic);
                resource_states.insert(address.clone(), unknown.mark(crate::cty::Marks::EPHEMERAL));
                Ok(None)
            }
            DagNode::Ephemeral { .. } => {
                let ctx = self.instance_ctx(node);
                (self
                    .ephemerals
                    .open_node(pm, node, ctx, resource_states, false))
                .await?;
                Ok(None)
            }
        }
    }

    /// A managed instance in a refresh-only plan: its stored object read again, as a no-op
    /// (see [`mark_refreshed`]); nothing for one not in state.
    async fn refresh_only_node(&self, node: &DagNode) -> Result<Option<PlannedChange>> {
        let DagNode::Resource {
            address,
            resource_type,
            provider_source,
            index,
            ..
        } = node
        else {
            return Ok(None);
        };
        let Some(stored) = self.prior_states.get(address) else {
            return Ok(None);
        };
        let pm = &self.pm;
        let schema = (pm.get_resource_schema(provider_source, resource_type).await)
            .ok()
            .flatten();
        let (state, upgraded) = upgrade_stored(
            pm,
            provider_source,
            resource_type,
            stored,
            schema.as_deref(),
        )
        .await
        .with_context(|| format!("{}: upgrading state failed", address))?;
        let padded = match schema {
            Some(ref s) => build_full_resource_config(&state, s),
            None => state,
        };
        let marks = &stored.sensitive_attrs;
        let read = refresh_object(
            pm,
            address,
            provider_source,
            resource_type,
            (&padded, Some(&padded)),
            &stored.private,
            marks,
        )
        .await?;
        match &read.new_state {
            Some(r) => {
                let typed = self.scope().state_value(address, r, marks);
                self.resource_states.insert(address.clone(), typed);
            }
            None => {
                self.resource_states.remove(address);
            }
        }
        let mut change = PlannedChange {
            address: address.clone(),
            resource_type: resource_type.clone(),
            provider_source: provider_source.clone(),
            prior_state: Some(padded),
            prior_private: stored.private.clone(),
            upgraded_schema_version: upgraded,
            index: resource_index_to_json(index.as_ref()),
            new_sensitive: stored.sensitive_attrs.clone(),
            prior_version: Some(stored.version),
            prior_fingerprint: Some(stored.fingerprint),
            ..PlannedChange::default()
        };
        mark_refreshed(&mut change, read.new_state, read.private);
        Ok(Some(change))
    }
}

/// The `check` blocks' scoped data sources of `ws` (their providers run too).
fn scoped(ws: &WorkspaceConfig) -> impl Iterator<Item = &crate::config::types::ResourceConfig> {
    ws.checks.iter().filter_map(|c| c.data.as_ref())
}

/// ReadResource of `prior` (`(object sent, object compared)`: drift is noted against the
/// second, padded to the schema as the plan's `resource_drift` compares it), with OpenTofu's `Refreshing state...` line and the JSON UI's messages
/// (`masked`: its sensitive paths).
async fn refresh_object(
    pm: &ProviderManager,
    address: &str,
    provider_source: &str,
    resource_type: &str,
    (prior, was): (&serde_json::Value, Option<&serde_json::Value>),
    private: &[u8],
    masked: &[String],
) -> Result<crate::provider::protocol::ReadResult> {
    let id = (prior.get("id").and_then(|v| v.as_str()))
        .map(|id| format!(" [id={}]", id))
        .unwrap_or_default();
    println!("{}: {}{}", address, "Refreshing state...".dimmed(), id);
    crate::output::json_ui::refresh_start(address, prior, masked);
    let read = pm
        .read_resource(provider_source, resource_type, prior, private)
        .await
        .with_context(|| format!("{}: refreshing state failed", address))?;
    crate::output::json_ui::refresh_complete(address, read.new_state.as_ref(), masked);
    match &read.new_state {
        Some(r) if was != Some(r) => crate::output::json_ui::record_drift(address, "update"),
        None => crate::output::json_ui::record_drift(address, "delete"),
        _ => {}
    }
    Ok(read)
}

/// ImportResourceState of `id`, then ReadResource for the whole object, as `oxid import` does:
/// exactly one object of `resource_type` that exists, refused otherwise. Returns it (padded to
/// the schema) and its private data, with OpenTofu's `Preparing import...` line.
async fn import_object(
    pm: &ProviderManager,
    address: &str,
    provider_source: &str,
    resource_type: &str,
    id: &str,
    schema: Option<&serde_json::Value>,
) -> Result<(serde_json::Value, Vec<u8>)> {
    println!("{address}: Preparing import... [id={id}]");
    let mut objects: Vec<_> = (pm.import_resource(provider_source, resource_type, id).await)
        .with_context(|| format!("{address}: importing id {id} failed"))?
        .into_iter()
        .filter(|r| r.type_name == resource_type)
        .collect();
    let object = match (objects.pop(), objects.is_empty()) {
        (Some(o), true) => o,
        (None, _) => anyhow::bail!(
            "{address}: Import returned no resources: the provider imported no {resource_type} \
             for id {id}."
        ),
        (Some(_), false) => anyhow::bail!(
            "{address}: Multiple import states not supported: the provider imported more than \
             one {resource_type} for id {id}."
        ),
    };
    let state = match schema {
        Some(s) => build_full_resource_config(&object.state, s),
        None => object.state,
    };
    let read = refresh_object(
        pm,
        address,
        provider_source,
        resource_type,
        (&state, None),
        &object.private_data,
        &[],
    )
    .await?;
    let Some(state) = read.new_state else {
        anyhow::bail!(
            "{address}: Cannot import non-existent remote object: While attempting to import an \
             existing object to \"{address}\", the provider detected that no object exists with \
             the given id. Only pre-existing objects can be imported; check that the id is \
             correct and that it is associated with the provider's configured region or \
             endpoint, or use \"oxid apply\" to create a new remote object for this resource."
        );
    };
    // Not in state yet: one holding an ephemeral input is refused, never stored (#87).
    super::journal::assert_no_ephemeral_json(&state)
        .with_context(|| format!("{address}: import refused"))?;
    Ok((state, read.private))
}

/// Whether applying `c` writes its row without a provider call first: an object a
/// refresh-only plan read (or found gone), or one an `import` block imports.
fn writes_row(c: &PlannedChange) -> bool {
    c.refreshed || c.importing.is_some()
}

/// The row saved for `object` at `c`'s address: the `stored` one with it (a refresh), or a new
/// one (an import), at the provider's schema version.
async fn object_row(
    pm: &ProviderManager,
    workspace_id: &str,
    c: &PlannedChange,
    stored: Option<&crate::state::models::ResourceState>,
    object: &serde_json::Value,
) -> Result<crate::state::models::ResourceState> {
    let schema = (pm
        .get_resource_schema(&c.provider_source, &c.resource_type)
        .await)
        .ok()
        .flatten();
    let mut row = match stored {
        Some(r) => r.clone(),
        None => {
            let to = crate::config::address::Address::parse(&c.address)?;
            let mut row = crate::state::models::ResourceState::new(
                workspace_id,
                &c.resource_type,
                &to.name,
                &c.address,
            );
            row.provider_source = c.provider_source.clone();
            row.index_key = to.key.as_ref().map(|k| k.stored());
            row.sensitive_attrs = c.new_sensitive.clone();
            row.status = crate::state::models::status::CREATED.into();
            row.skip_destroy = c.save_skip_destroy.unwrap_or(false);
            row
        }
    };
    row.attributes_json = serde_json::to_string(object)?;
    row.private = match c.importing {
        Some(_) => c.prior_private.clone(),
        None => c.planned_private.clone(),
    };
    if let Some(v) = schema.as_deref().and_then(schema_version_of) {
        row.schema_version = Some(v);
    }
    row.updated_at = chrono::Utc::now().to_rfc3339();
    Ok(row)
}

/// An `import` block's target as a plan has it: the block and the instance key (`each`) its
/// `id` is evaluated with.
#[derive(Debug, Clone)]
struct PlanImport {
    block: crate::config::types::ImportBlock,
    key: Option<ResourceIndex>,
}

impl PlanImport {
    /// The id, evaluated in the root module's `ctx` once what it reads is planned: known, not
    /// sensitive, a string, as OpenTofu requires.
    fn id(&self, ctx: &EvalContext) -> Result<String> {
        let at = (self.block.location.as_ref())
            .map(|l| format!("{}:{}: ", l.file, l.line))
            .unwrap_or_default();
        let invalid = |why: &str| anyhow::anyhow!("{at}Invalid import id argument: {why}");
        let ctx = ctx.clone().with_index(self.key.as_ref());
        let v = super::eval::eval(&self.block.id, &ctx)
            .with_context(|| format!("{at}in the import block's `id`"))?;
        let marks = v.has_marks().then(|| v.clone().unmark_deep().1);
        if marks.is_some_and(|m| m.contains(crate::cty::Marks::SENSITIVE)) {
            return Err(invalid("The import ID cannot be sensitive."));
        }
        // It becomes the object's `id`, stored in state: never an ephemeral value (#87).
        if marks.is_some_and(|m| m.contains(crate::cty::Marks::EPHEMERAL)) {
            return Err(invalid("The import ID cannot be ephemeral."));
        }
        let v = v.unmark_deep().0;
        if !v.is_wholly_known() {
            return Err(invalid(
                "The import block \"id\" argument depends on resource attributes that cannot be \
                 determined until apply, so oxid cannot plan to import this resource.",
            ));
        }
        if v.is_null() {
            return Err(invalid("The import ID cannot be null."));
        }
        match crate::cty::convert(&v, &crate::cty::Type::String) {
            Ok(Value::String(s)) => Ok(s.to_string()),
            _ => Err(invalid("The import ID must be a string.")),
        }
    }
}

/// The `import` blocks' targets the graph expanded (`targets`, by instance address), each with
/// its block and the `for_each` key that names it, evaluated in the root scope (`scope`).
fn plan_imports(
    workspace: &WorkspaceConfig,
    targets: &std::collections::BTreeMap<String, resource_graph::ImportTarget>,
    scope: EvalScope,
    var_defaults: &HashMap<String, Value>,
    states: &Arc<DashMap<String, Value>>,
) -> Result<HashMap<String, PlanImport>> {
    let mut out = HashMap::new();
    if targets.is_empty() {
        return Ok(out);
    }
    let ctx = EvalContext::with_states(var_defaults.clone(), Arc::clone(states))
        .with_scope(Arc::new(scope));
    for block in &workspace.imports {
        let keys = match &block.for_each {
            None => vec![None],
            Some(e) => {
                let v = super::eval::eval(e, &ctx).context("in an import block's `for_each`")?;
                (resource_graph::for_each_value("import", v)?.into_iter())
                    .map(|(k, v)| Some(ResourceIndex::ForEach(k, Arc::new(v))))
                    .collect()
            }
        };
        for key in keys {
            let Some(address) = import_to(&block.to, &ctx.clone().with_index(key.as_ref())) else {
                continue;
            };
            if targets.contains_key(&address) {
                let block = block.clone();
                out.insert(address, PlanImport { block, key });
            }
        }
    }
    Ok(out)
}

/// The instance address an import block's `to` names with its keys evaluated in `ctx`
/// (checked when the graph was built, so `None` for one that does not evaluate).
fn import_to(to: &crate::config::types::Expression, ctx: &EvalContext) -> Option<String> {
    let crate::config::types::Expression::Reference(parts) = to else {
        return None;
    };
    let mut out = String::new();
    for part in parts {
        if part.starts_with('[') {
            match super::eval::eval_index(part, ctx).ok()?.unmark_deep().0 {
                Value::Number(n) if n.is_int() => out.push_str(&format!("[{}]", n.text())),
                Value::String(s) => out.push_str(&format!("[\"{s}\"]")),
                _ => return None,
            }
        } else {
            if !out.is_empty() {
                out.push('.');
            }
            out.push_str(part);
        }
    }
    Some(out)
}

/// `action_reason` of a `check` block's scoped data source, read during the plan and again at
/// apply.
const READ_BECAUSE_CHECK_NESTED: &str = "read_because_check_nested";

/// A `check` block's scoped data source could not be read: OpenTofu's warning (the provider's
/// diagnostic), never an error.
fn warn_check_read(address: &str, e: &anyhow::Error) {
    let text = super::eval::mask_run_secrets(&format!("{e:#}"));
    let (summary, detail) = crate::output::json_ui::split_error(&text);
    match crate::output::json_ui::enabled() {
        true => crate::output::json_ui::warn_later(&summary, &detail),
        false => eprintln!(
            "\n{} {summary}\n\n  with {address},\n\n{detail}\n",
            "Warning:".yellow().bold()
        ),
    }
}

/// A `check` block's result in `ctx` (its module instance): each assertion evaluated as
/// OpenTofu does, a failure or an error being a failure (OpenTofu warns of both), one not known
/// yet unknown.
fn check_result(
    address: &str,
    check: &crate::config::types::CheckBlock,
    ctx: &EvalContext,
) -> CheckResult {
    let mut failures = Vec::new();
    let mut unknown = false;
    for rule in &check.asserts {
        match assertion(rule, ctx) {
            Ok(Some(true)) => {}
            Ok(Some(false)) => failures.push(assertion_message(rule, ctx)),
            Ok(None) => unknown = true,
            Err(e) => failures.push(super::eval::mask_run_secrets(&format!("{e:#}"))),
        }
    }
    let status = match (failures.is_empty(), unknown) {
        (false, _) => CheckStatus::Fail,
        (true, true) => CheckStatus::Unknown,
        (true, false) => CheckStatus::Pass,
    };
    CheckResult {
        address: address.to_string(),
        status,
        failures,
    }
}

/// An assertion's condition: `None` while unknown.
fn assertion(
    rule: &crate::config::types::ValidationRule,
    ctx: &EvalContext,
) -> Result<Option<bool>> {
    let v = super::eval::eval(&rule.condition, ctx)?;
    if !v.is_wholly_known() {
        return Ok(None);
    }
    let v = v.unmark_deep().0;
    match crate::cty::convert(&v, &crate::cty::Type::Bool) {
        Ok(Value::Bool(b)) if !v.is_null() => Ok(Some(b)),
        _ => anyhow::bail!(
            "Invalid condition result: a bool is required, got {}",
            v.ty().friendly_name()
        ),
    }
}

/// A failed assertion's `error_message`, as OpenTofu shows it. One that refers to an ephemeral
/// or a sensitive value is not shown: OpenTofu's warning about it instead (given here), and the
/// failure says so.
fn assertion_message(rule: &crate::config::types::ValidationRule, ctx: &EvalContext) -> String {
    let v = match super::eval::eval(&rule.error_message, ctx) {
        Ok(v) => v,
        Err(e) => return format!("Invalid error message: {e:#}"),
    };
    let (v, marks) = v.unmark_deep();
    let hidden = match marks {
        m if m.contains(crate::cty::Marks::EPHEMERAL) => Some((
            "ephemeral",
            "removing references to ephemeral values or by utilizing the builtin \
             ephemeralasnull() function",
        )),
        m if m.contains(crate::cty::Marks::SENSITIVE) => Some((
            "sensitive",
            "removing references to sensitive values, or by carefully using the \
             nonsensitive() function if the expression will not reveal the sensitive data",
        )),
        _ => None,
    };
    if let Some((kind, fix)) = hidden {
        let summary = format!("Error message refers to {kind} values");
        let detail = format!(
            "The error expression used to explain this condition refers to {kind} values, so \
             oxid will not display the resulting message.\n\nYou can correct this by {fix}."
        );
        eprintln!("\n{} {summary}\n\n{detail}\n", "Warning:".yellow().bold());
        crate::output::json_ui::warn_later(&summary, &detail);
        return "This check failed, but has an invalid error message as described in the other \
                accompanying messages."
            .into();
    }
    match crate::cty::convert(&v, &crate::cty::Type::String) {
        Ok(Value::String(s)) if !s.trim().is_empty() => s.trim().to_string(),
        _ => "Failed to evaluate condition error message.".into(),
    }
}

// ─── Helper Functions ────────────────────────────────────────────────────────

/// Build a map from provider local name to source string.
pub fn build_provider_map(workspace: &WorkspaceConfig) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for provider in &workspace.providers {
        map.insert(provider.name.clone(), provider.source.clone());
    }

    // Also add from terraform_settings.required_providers
    if let Some(ref tf) = workspace.terraform_settings {
        for (name, req) in &tf.required_providers {
            map.insert(name.clone(), req.source.clone());
        }
    }

    map
}

/// Build the Terraform-compatible `configuration` section for JSON plan output.
fn build_plan_configuration(
    workspace: &WorkspaceConfig,
    var_defaults: &HashMap<String, Value>,
    shapes: &BlockShapes,
) -> serde_json::Value {
    // --- Variables ---
    let mut variables = serde_json::Map::new();
    for var in &workspace.variables {
        let mut var_obj = serde_json::Map::new();
        if let Some(t) = variable_type_json(var) {
            var_obj.insert("type".into(), t);
        }
        if let Some(ref desc) = var.description {
            var_obj.insert("description".into(), serde_json::json!(desc));
        }
        // As in Terraform, the declared default, never a value set from input (a secret, say).
        let declared = match var.from_input {
            false => var_defaults.get(&var.name).cloned(),
            true => var.config_default.clone().and_then(|d| {
                let only = VariableConfig {
                    default: Some(d),
                    from_input: false,
                    validation: vec![],
                    ..var.clone()
                };
                let ws = WorkspaceConfig {
                    variables: vec![only],
                    ..Default::default()
                };
                super::eval::build_variable_defaults(&ws)
                    .ok()?
                    .remove(&var.name)
            }),
        };
        match declared {
            Some(ref default) => var_obj.insert(
                "default".into(),
                super::eval::to_json(default).unwrap_or(serde_json::Value::Null),
            ),
            None => var_obj.insert("required".into(), serde_json::json!(true)),
        };
        if var.sensitive {
            var_obj.insert("sensitive".into(), serde_json::json!(true));
        }
        if var.ephemeral {
            var_obj.insert("ephemeral".into(), serde_json::json!(true));
        }
        if let Some(ref d) = var.deprecated {
            var_obj.insert("deprecated".into(), serde_json::json!(d));
        }
        variables.insert(var.name.clone(), serde_json::Value::Object(var_obj));
    }

    let mut configs = ProviderConfigs::new();
    provider_configs(workspace, "", None, &mut configs);
    let mut root = module_configuration(workspace, "", shapes);
    normalize_provider_keys(&mut root, &configs);
    if !variables.is_empty() {
        root.insert("variables".into(), serde_json::Value::Object(variables));
    }
    // An entry that takes its configuration from a caller is not listed: resources name the
    // caller's.
    let provider_config: serde_json::Map<String, serde_json::Value> = (configs.into_iter())
        .filter(|(_, (_, parent))| parent.is_empty())
        .map(|(k, (entry, _))| (k, entry))
        .collect();
    let mut out = serde_json::json!({ "root_module": root });
    if !provider_config.is_empty() {
        out["provider_config"] = serde_json::Value::Object(provider_config);
    }
    out
}

/// Provider configurations of plan JSON's `configuration`, by key (`aws`, `module.a:aws.west`):
/// each entry with the key of the caller's configuration it takes, if any (else empty).
type ProviderConfigs = BTreeMap<String, (serde_json::Value, String)>;

/// `provider` in module `addr`, as OpenTofu keys provider configurations (`opaqueProviderKey`).
fn provider_key(provider: &str, addr: &str) -> String {
    match addr {
        "" => provider.to_string(),
        _ => format!("{addr}:{provider}"),
    }
}

/// OpenTofu's `findSourceProviderKey`: from `start` up the callers while the configuration is
/// of the provider `fqn`, the last one found (empty if none).
fn source_provider_key(start: &str, fqn: &str, m: &ProviderConfigs) -> String {
    let (mut found, mut key) = (String::new(), start.to_string());
    while let Some((_, parent)) = m.get(&key).filter(|(e, _)| e["full_name"] == fqn) {
        found = key;
        key = parent.clone();
    }
    found
}

/// OpenTofu's `marshalProviderConfigs` for the module `ws` at `path` (its caller at `parent`):
/// its `provider` blocks, its `required_providers` (with their aliases) and the providers its
/// resources imply, then what each module call passes (`providers = {...}`) and the called
/// modules' own. A child's entry for a provider its caller has records the caller's key.
fn provider_configs(
    ws: &WorkspaceConfig,
    path: &str,
    parent: Option<&str>,
    m: &mut ProviderConfigs,
) {
    let local_sources = build_provider_map(ws);
    let fqn_of = |local: &str| {
        provider_fqn(
            &(local_sources.get(local).cloned())
                .unwrap_or_else(|| resource_graph::default_source(local)),
        )
    };
    let entry = |name: &str, fqn: &str| {
        let mut e = serde_json::json!({ "name": name, "full_name": fqn });
        if !path.is_empty() {
            e["module_address"] = serde_json::json!(path);
        }
        e
    };
    // `ProviderRequirementsShallow`: the providers this module names, by registry address.
    let mut reqs: Vec<String> = Vec::new();
    let required = ws
        .terraform_settings
        .iter()
        .flat_map(|t| &t.required_providers);
    let implied = (ws
        .resources
        .iter()
        .chain(&ws.data_sources)
        .chain(scoped(ws))
        .chain(&ws.ephemerals))
    .map(|r| {
        let local = (r.provider_ref.as_deref())
            .unwrap_or_else(|| r.resource_type.split('_').next().unwrap_or("aws"));
        fqn_of(local.split('.').next().unwrap_or(local))
    });
    let fqns = (required.clone().map(|(_, r)| provider_fqn(&r.source)))
        .chain(implied)
        .chain(ws.providers.iter().map(|p| fqn_of(&p.name)));
    for fqn in fqns {
        if !reqs.contains(&fqn) {
            reqs.push(fqn);
        }
    }

    for provider in &ws.providers {
        let fqn = fqn_of(&provider.name);
        let blocks = provider.block_paths.clone().unwrap_or_default();
        let mut expressions = serde_json::Map::new();
        for (key, expr) in &provider.config {
            let e = argument_config_json(expr, key, &blocks, None);
            if !e.is_null() {
                expressions.insert(key.clone(), e);
            }
        }
        let local = match provider.alias {
            Some(ref alias) => format!("{}.{}", provider.name, alias),
            None => provider.name.clone(),
        };
        let mut e = entry(&provider.name, &fqn);
        if let Some(ref alias) = provider.alias {
            e["alias"] = serde_json::json!(alias);
        }
        if let Some(v) = json_version_constraint(ws, &fqn) {
            e["version_constraint"] = serde_json::json!(v);
        }
        if !expressions.is_empty() {
            e["expressions"] = serde_json::Value::Object(expressions);
        }
        m.insert(provider_key(&local, path), (e, String::new()));
    }

    for (name, req) in required {
        let fqn = provider_fqn(&req.source);
        let mut e = entry(name, &fqn);
        if let Some(v) = json_version_constraint(ws, &fqn) {
            e["version_constraint"] = serde_json::json!(v);
        }
        for alias in &req.configuration_aliases {
            let key = provider_key(alias, path);
            m.entry(key).or_insert_with(|| (e.clone(), String::new()));
        }
        let key = provider_key(name, path);
        if m.contains_key(&key) {
            continue;
        }
        let from = (parent.map(|p| source_provider_key(&provider_key(name, p), &fqn, m)))
            .unwrap_or_default();
        m.insert(key, (e, from));
    }

    // Only a default configuration is implied, so its name is the provider's type.
    for fqn in &reqs {
        let name = fqn.rsplit('/').next().unwrap_or(fqn);
        let key = provider_key(name, path);
        if m.contains_key(&key) {
            continue;
        }
        let from = (parent.map(|p| source_provider_key(&provider_key(name, p), fqn, m)))
            .unwrap_or_default();
        m.insert(key, (entry(name, fqn), from));
    }

    for call in &ws.modules {
        let Some(child) = call.child.as_deref() else {
            continue;
        };
        let child_path = provider_call_path(path, &call.name);
        let child_sources = build_provider_map(child);
        let mut passed: Vec<_> = call.providers.iter().collect();
        passed.sort();
        for (in_child, in_parent) in passed {
            let local = in_child.split('.').next().unwrap_or(in_child);
            let fqn = provider_fqn(
                &(child_sources.get(local).cloned())
                    .unwrap_or_else(|| resource_graph::default_source(local)),
            );
            let mut e = serde_json::json!({ "name": in_child, "full_name": fqn });
            e["module_address"] = serde_json::json!(child_path);
            let in_parent = resource_graph::split_provider_key(in_parent).0;
            let from = source_provider_key(&provider_key(in_parent, path), &fqn, m);
            m.insert(provider_key(in_child, &child_path), (e, from));
        }
        provider_configs(child, &child_path, Some(path), m);
    }
}

/// `module.<name>` called from the module at `path`.
fn provider_call_path(path: &str, name: &str) -> String {
    match path {
        "" => format!("module.{name}"),
        p => format!("{p}.module.{name}"),
    }
}

/// OpenTofu's `normalizeModuleProviderKeys`: a resource whose configuration comes from a
/// caller names the caller's.
fn normalize_provider_keys(
    module: &mut serde_json::Map<String, serde_json::Value>,
    m: &ProviderConfigs,
) {
    for r in (module.get_mut("resources").and_then(|r| r.as_array_mut()))
        .into_iter()
        .flatten()
    {
        let key = r["provider_config_key"].as_str().unwrap_or_default();
        if let Some((_, parent)) = m.get(key).filter(|(_, p)| m.contains_key(p)) {
            r["provider_config_key"] = serde_json::json!(parent);
        }
    }
    for call in (module
        .get_mut("module_calls")
        .and_then(|c| c.as_object_mut()))
    .into_iter()
    .flat_map(|c| c.values_mut())
    {
        if let Some(child) = call.get_mut("module").and_then(|c| c.as_object_mut()) {
            normalize_provider_keys(child, m);
        }
    }
}

/// The `resources` and `module_calls` of the module `ws` at the path `path` (no instance
/// keys) in plan JSON's `configuration`, as `tofu show -json` writes them; a child's
/// `variables` too (the root's are the caller's). A resource's `provider_config_key` is
/// `<path>:<its provider configuration>`, until [`normalize_provider_keys`].
fn module_configuration(
    ws: &WorkspaceConfig,
    path: &str,
    shapes: &BlockShapes,
) -> serde_json::Map<String, serde_json::Value> {
    let local_sources = build_provider_map(ws);
    let resource_key = |r: &crate::config::types::ResourceConfig| {
        let local = (r.provider_ref.as_deref())
            .map(|p| resource_graph::split_provider_key(p).0)
            .unwrap_or_else(|| r.resource_type.split('_').next().unwrap_or("aws"));
        provider_key(local, path)
    };
    let mut resources = Vec::new();
    // A check block's scoped data source is listed with the others, as OpenTofu lists it.
    let all = (ws.resources.iter().map(|r| (r, "managed")))
        .chain(
            ws.data_sources
                .iter()
                .chain(scoped(ws))
                .map(|d| (d, "data")),
        )
        .chain(ws.ephemerals.iter().map(|e| (e, "ephemeral")));
    for (resource, mode) in all {
        let data = mode == "data";
        let mut expressions = serde_json::Map::new();
        let local = (resource.provider_ref.as_deref())
            .unwrap_or_else(|| resource.resource_type.split('_').next().unwrap_or("aws"));
        let local = local.split('.').next().unwrap_or(local);
        let source = (local_sources.get(local).cloned())
            .unwrap_or_else(|| resource_graph::default_source(local));
        // shortcut: no shapes of ephemeral types (their nested blocks are written as lists);
        // load ephemeral schemas in `block_shapes` when one with nested blocks needs it.
        let shape = (shapes.get(&(data, provider_fqn(&source), resource.resource_type.clone())))
            .filter(|_| mode != "ephemeral");
        for (key, expr) in &resource.attributes {
            let e = argument_config_json(expr, key, &resource.block_paths, shape);
            if !e.is_null() {
                expressions.insert(key.clone(), e);
            }
        }
        let prefix = match mode {
            "managed" => String::new(),
            m => format!("{m}."),
        };
        let mut entry = serde_json::json!({
            "address": format!("{prefix}{}.{}", resource.resource_type, resource.name),
            "mode": mode,
            "type": resource.resource_type,
            "name": resource.name,
            "provider_config_key": resource_key(resource),
            "schema_version": 0
        });
        if !expressions.is_empty() {
            entry["expressions"] = serde_json::Value::Object(expressions);
        }
        set_expression(&mut entry, "count_expression", resource.count.as_ref());
        set_expression(
            &mut entry,
            "for_each_expression",
            resource.for_each.as_ref(),
        );
        if !resource.depends_on.is_empty() {
            entry["depends_on"] = serde_json::json!(resource.depends_on);
        }
        let provisioners = &resource.provisioners;
        if let Some(p) =
            crate::output::formatter::provisioners_json(provisioners, expr_to_config_json)
        {
            entry["provisioners"] = p;
        }
        resources.push(entry);
    }
    // Managed resources, data sources, then ephemeral resources, each by address, as OpenTofu
    // lists them.
    resources.sort_by(|a, b| {
        let rank =
            |m: &serde_json::Value| ["managed", "data", "ephemeral"].iter().position(|x| m == x);
        let key = |r: &serde_json::Value| (rank(&r["mode"]), r["address"].to_string());
        key(a).cmp(&key(b))
    });
    let mut out = serde_json::Map::new();
    if !resources.is_empty() {
        out.insert("resources".into(), serde_json::Value::Array(resources));
    }
    let mut outputs = serde_json::Map::new();
    for o in &ws.outputs {
        let mut entry = serde_json::json!({ "expression": expr_to_config_json(&o.value) });
        if o.sensitive {
            entry["sensitive"] = serde_json::json!(true);
        }
        if o.ephemeral {
            entry["ephemeral"] = serde_json::json!(true);
        }
        if let Some(ref d) = o.deprecated {
            entry["deprecated"] = serde_json::json!(d);
        }
        if let Some(ref d) = o.description {
            entry["description"] = serde_json::json!(d);
        }
        if !o.depends_on.is_empty() {
            entry["depends_on"] = serde_json::json!(o.depends_on);
        }
        outputs.insert(o.name.clone(), entry);
    }
    if !outputs.is_empty() {
        out.insert("outputs".into(), serde_json::Value::Object(outputs));
    }
    let mut calls = serde_json::Map::new();
    for m in &ws.modules {
        let mut expressions = serde_json::Map::new();
        for (key, expr) in &m.variables {
            expressions.insert(key.clone(), expr_to_config_json(expr));
        }
        let mut call = serde_json::json!({ "source": m.source });
        if !expressions.is_empty() {
            call["expressions"] = serde_json::Value::Object(expressions);
        }
        if let Some(ref v) = m.version {
            call["version_constraint"] = serde_json::json!(v);
        }
        set_expression(&mut call, "count_expression", m.count.as_ref());
        set_expression(&mut call, "for_each_expression", m.for_each.as_ref());
        if !m.depends_on.is_empty() {
            call["depends_on"] = serde_json::json!(m.depends_on);
        }
        if let Some(child) = m.child.as_deref() {
            let child_path = provider_call_path(path, &m.name);
            let mut module = module_configuration(child, &child_path, shapes);
            let mut variables = serde_json::Map::new();
            for v in &child.variables {
                let mut entry = serde_json::Map::new();
                // Converted to its type (optional attributes null), as OpenTofu writes it.
                let only = WorkspaceConfig {
                    variables: vec![VariableConfig {
                        validation: vec![],
                        ..v.clone()
                    }],
                    ..Default::default()
                };
                let default = (v.default.as_ref())
                    .and_then(|_| super::eval::build_variable_defaults(&only).ok())
                    .and_then(|mut d| d.remove(&v.name))
                    .and_then(|d| super::eval::to_json(&d).ok());
                match default {
                    Some(d) => entry.insert("default".into(), d),
                    None => entry.insert("required".into(), serde_json::json!(true)),
                };
                if let Some(t) = variable_type_json(v) {
                    entry.insert("type".into(), t);
                }
                if let Some(ref d) = v.description {
                    entry.insert("description".into(), serde_json::json!(d));
                }
                if v.sensitive {
                    entry.insert("sensitive".into(), serde_json::json!(true));
                }
                if v.ephemeral {
                    entry.insert("ephemeral".into(), serde_json::json!(true));
                }
                if let Some(ref d) = v.deprecated {
                    entry.insert("deprecated".into(), serde_json::json!(d));
                }
                variables.insert(v.name.clone(), serde_json::Value::Object(entry));
            }
            if !variables.is_empty() {
                module.insert("variables".into(), serde_json::Value::Object(variables));
            }
            call["module"] = serde_json::Value::Object(module);
        }
        calls.insert(m.name.clone(), call);
    }
    if !calls.is_empty() {
        out.insert("module_calls".into(), serde_json::Value::Object(calls));
    }
    out
}

/// A variable's declared type as plan JSON's `configuration` writes it.
fn variable_type_json(var: &VariableConfig) -> Option<serde_json::Value> {
    let ty = var.var_type.as_ref()?;
    let constraint = crate::cty::typeexpr::parse(ty, &super::eval::optional_default).ok()?;
    // `any` is written as no type.
    (constraint.ty != crate::cty::types::Type::Dynamic).then(|| constraint.ty.to_json())
}

/// Sets `entry[field]` to `expr` as [`expr_to_config_json`] writes it, unless that is `{}`
/// (OpenTofu leaves such a `count` or `for_each` out).
fn set_expression(
    entry: &mut serde_json::Value,
    field: &str,
    expr: Option<&crate::config::types::Expression>,
) {
    let e = expr.map(expr_to_config_json);
    if let Some(e) = e.filter(|e| e.as_object().is_none_or(|m| !m.is_empty())) {
        entry[field] = e;
    }
}

/// An argument of a resource or provider in plan JSON's `configuration`: a nested block (its
/// dotted path in `blocks`) as the list of its bodies, each body's arguments by name; any
/// other argument as [`expr_to_config_json`]. `dynamic` blocks are left out, as OpenTofu leaves
/// them out: null when the block has only those.
fn argument_config_json(
    expr: &crate::config::types::Expression,
    path: &str,
    blocks: &HashSet<String>,
    shapes: Option<&BTreeMap<String, BlockShape>>,
) -> serde_json::Value {
    let name = path.rsplit('.').next().unwrap_or(path);
    let shape = shapes.and_then(|s| s.get(name));
    use crate::config::types::{Expression, Value};
    let as_expr = |v: &Value| match v {
        Value::Expr(e) => (**e).clone(),
        v => Expression::Literal(v.clone()),
    };
    let dynamic =
        |v: &Value| matches!(v, Value::Expr(e) if matches!(**e, Expression::DynamicBlocks { .. }));
    let bodies: Vec<&Value> = match expr {
        _ if !blocks.contains(path) => return expr_to_config_json(expr),
        Expression::DynamicBlocks { .. } => return serde_json::Value::Null,
        Expression::Literal(v @ Value::Map(_)) => vec![v],
        Expression::Literal(Value::List(items)) => {
            let statics: Vec<&Value> = items.iter().filter(|v| !dynamic(v)).collect();
            if statics.is_empty() && !items.is_empty() {
                return serde_json::Value::Null;
            }
            statics
        }
        _ => vec![],
    };
    let inner = shape.map(|s| &s.blocks);
    let bodies = bodies.into_iter().map(|b| match b {
        Value::Map(entries) => serde_json::Value::Object(
            entries
                .iter()
                .filter_map(|(k, v)| {
                    let at = format!("{path}.{k}");
                    let e = argument_config_json(&as_expr(v), &at, blocks, inner);
                    (!e.is_null()).then(|| (k.clone(), e))
                })
                .collect(),
        ),
        v => expr_to_config_json(&as_expr(v)),
    });
    let mut bodies: Vec<serde_json::Value> = bodies.collect();
    // A single (or group) block is its body, as OpenTofu writes it with the schema.
    match shape.map(|s| s.nesting) {
        Some(1 | 5) if bodies.len() == 1 => bodies.remove(0),
        _ => serde_json::Value::Array(bodies),
    }
}

/// An expression as plan JSON's `configuration` writes it (OpenTofu's `marshalExpression`):
/// its references (see [`config_references`]); else, with no function calls, its value; else
/// `{}`.
fn expr_to_config_json(expr: &crate::config::types::Expression) -> serde_json::Value {
    let mut refs = Vec::new();
    config_references(expr, &mut Vec::new(), &mut refs);
    // Then the provider functions it calls (OpenTofu's `ReferencesInExpr`).
    expr.walk(&mut |e| match e {
        crate::config::types::Expression::FunctionCall { name, .. }
            if name.starts_with("provider::") =>
        {
            refs.push(name.clone())
        }
        _ => {}
    });
    if !refs.is_empty() {
        return serde_json::json!({ "references": refs });
    }
    let constant = crate::hcl::parser::check_constant(expr).ok().and_then(|_| {
        super::eval::eval_expression(expr, &EvalContext::plan_only(HashMap::new())).ok()
    });
    match constant {
        Some(v) => serde_json::json!({ "constant_value": v }),
        None => serde_json::json!({}),
    }
}

/// The references of `expr` in source order, as OpenTofu lists them in plan JSON: each
/// reference, then the shorter traversals it is made of down to the object it names
/// (`var.m.a.b`, `var.m.a`, `var.m`), then the resource or module call of a keyed instance
/// or of an output (`null_resource.c[0]` adds `null_resource.c`, `module.c.o` adds
/// `module.c`). Names `bound` by `for`, splats and `dynamic` are not references.
fn config_references(
    expr: &crate::config::types::Expression,
    bound: &mut Vec<String>,
    out: &mut Vec<String>,
) {
    use crate::config::types::{Expression, TemplatePart, Value};
    fn value(v: &Value, bound: &mut Vec<String>, out: &mut Vec<String>) {
        match v {
            Value::Expr(e) => config_references(e, bound, out),
            Value::List(items) => items.iter().for_each(|i| value(i, bound, out)),
            Value::Map(entries) => {
                for (k, v) in entries {
                    // A key written as an expression (`(local.k) = 1`) is a template.
                    if k.contains("${") || k.contains("%{") {
                        if let Ok(e) = crate::hcl::parser::parse_template(k) {
                            config_references(&e, bound, out);
                        }
                    }
                    value(v, bound, out);
                }
            }
            _ => {}
        }
    }
    fn template(parts: &[TemplatePart], bound: &mut Vec<String>, out: &mut Vec<String>) {
        for p in parts {
            match p {
                TemplatePart::Literal(_) => {}
                TemplatePart::Interpolation(e) => config_references(e, bound, out),
                TemplatePart::If {
                    condition,
                    then_parts,
                    else_parts,
                } => {
                    config_references(condition, bound, out);
                    template(then_parts, bound, out);
                    template(else_parts, bound, out);
                }
                TemplatePart::For {
                    key_var,
                    value_var,
                    collection,
                    body,
                } => {
                    config_references(collection, bound, out);
                    let n = bound.len();
                    bound.extend(key_var.iter().cloned().chain([value_var.clone()]));
                    template(body, bound, out);
                    bound.truncate(n);
                }
            }
        }
    }
    let mut each = |e: &Expression, bound: &mut Vec<String>| config_references(e, bound, out);
    match expr {
        Expression::Literal(v) => value(v, bound, out),
        Expression::Reference(parts) => reference_traversals(parts, bound, out),
        Expression::FunctionCall { args, .. } => args.iter().for_each(|a| each(a, bound)),
        Expression::Conditional {
            condition,
            true_val,
            false_val,
        } => [condition, true_val, false_val]
            .into_iter()
            .for_each(|e| each(e, bound)),
        Expression::ForExpr {
            collection,
            key_var,
            val_var,
            key_expr,
            value_expr,
            condition,
            ..
        } => {
            each(collection, bound);
            let n = bound.len();
            bound.extend(key_var.iter().cloned().chain([val_var.clone()]));
            for e in [key_expr.as_ref(), Some(value_expr), condition.as_ref()]
                .into_iter()
                .flatten()
            {
                each(e, bound);
            }
            bound.truncate(n);
        }
        Expression::Template(parts) => template(parts, bound, out),
        Expression::Index { collection, key } => {
            each(collection, bound);
            each(key, bound);
        }
        Expression::GetAttr { object, .. } => each(object, bound),
        Expression::BinaryOp { left, right, .. } => {
            each(left, bound);
            each(right, bound);
        }
        Expression::UnaryOp { operand, .. } => each(operand, bound),
        Expression::Splat { source, each: item } => {
            each(source, bound);
            bound.push(super::eval::SPLAT_ITEM.to_string());
            each(item, bound);
            bound.pop();
        }
        Expression::DynamicBlocks {
            for_each,
            iterator,
            content,
        } => {
            each(for_each, bound);
            bound.push(iterator.clone());
            each(content, bound);
            bound.pop();
        }
    }
}

/// [`config_references`] of one reference's parts (`["null_resource", "c", "[0]", "id"]`).
fn reference_traversals(parts: &[String], bound: &mut Vec<String>, out: &mut Vec<String>) {
    // A literal key (`[0]`, `["k"]`) continues the traversal; an expression or a splat ends it.
    let literal = |p: &str| {
        p.strip_prefix('[')
            .and_then(|p| p.strip_suffix(']'))
            .is_some_and(|k| {
                k.parse::<u64>().is_ok()
                    || (k.len() >= 2 && k.starts_with('"') && k.ends_with('"') && !k.contains("${"))
            })
    };
    let index = |p: &str| p.starts_with('[');
    let join = |ps: &[String]| {
        let mut s = String::new();
        for p in ps {
            if !s.is_empty() && !index(p) {
                s.push('.');
            }
            s.push_str(p);
        }
        s
    };
    let Some(first) = parts.first() else {
        return;
    };
    if !bound.contains(first) && parts.len() > 1 {
        // The object named: the subject, and an address it adds after the traversals.
        let named = match parts[0].as_str() {
            "data" | "ephemeral" => 3,
            // `self.a.b`: the subject is `self` (OpenTofu's `addrs.Self`).
            "self" => 1,
            _ => 2,
        }
        .min(parts.len());
        let keyed = parts.get(named).is_some_and(|p| literal(p));
        let mut subject = named + usize::from(keyed);
        let mut extra = keyed.then(|| join(&parts[..named]));
        if parts[0] == "module" {
            // `module.c.o` / `module.c[0].o`: the output, then the call instance.
            if parts.get(subject).is_some_and(|p| !index(p)) {
                extra = Some(join(&parts[..subject]));
                subject += 1;
            }
        }
        let end = (subject..parts.len())
            .find(|&i| index(&parts[i]) && !literal(&parts[i]))
            .unwrap_or(parts.len());
        for i in (subject + 1..=end).rev() {
            out.push(join(&parts[..i]));
        }
        out.push(join(&parts[..subject.min(parts.len())]));
        out.extend(extra);
    }
    // Index expressions, in order.
    for i in crate::config::types::reference_indexes(parts).filter(|i| !literal(&format!("[{i}]")))
    {
        if let Ok(e) = crate::hcl::parser::parse_expression_str(i) {
            config_references(&e, bound, out);
        }
    }
}

/// Build the full provider config object with all schema attributes.
/// cty msgpack requires ALL attributes to be present (null for unset ones).
pub fn build_full_provider_config(
    user_config: &serde_json::Value,
    schema: &serde_json::Value,
    blocks: Option<&HashSet<String>>,
) -> Result<serde_json::Value> {
    let Some(provider_schema) = schema.get("provider").filter(|p| p.get("block").is_some()) else {
        return Ok(user_config.clone());
    };
    let block = &provider_schema["block"];
    let names = |key: &str, field: &str| -> Vec<String> {
        block
            .get(key)
            .and_then(|a| a.as_array())
            .map(|items| {
                items
                    .iter()
                    .filter_map(|i| i.get(field).and_then(|n| n.as_str()).map(String::from))
                    .collect()
            })
            .unwrap_or_default()
    };
    let mut known = names("attributes", "name");
    known.extend(names("block_types", "type_name"));
    if let Some(obj) = user_config.as_object() {
        if let Some(bad) = obj.keys().find(|k| !known.contains(k)) {
            anyhow::bail!("unsupported provider argument or block `{}`", bad);
        }
    }
    // Decoded as resources are, so nested blocks (assume_role, default_tags) are kept
    decode_config(user_config, provider_schema, blocks)
}

/// String values of `sensitive = true` variables: anything showing one is masked in output.
pub fn sensitive_values(
    workspace: &WorkspaceConfig,
    var_values: &HashMap<String, Value>,
) -> Vec<String> {
    let mut out = Vec::new();
    // An ephemeral one's too: never shown, as never stored.
    for var in workspace
        .variables
        .iter()
        .filter(|v| v.sensitive || v.ephemeral)
    {
        if let Some(v) = var_values
            .get(&var.name)
            .and_then(|v| super::eval::to_json(v).ok())
        {
            strings(&v, &mut out);
        }
    }
    out
}

/// The string leaves of `v` (empty and not yet known ones skipped).
fn strings(v: &serde_json::Value, out: &mut Vec<String>) {
    match v {
        serde_json::Value::String(s) if !s.is_empty() && s != UNKNOWN_SENTINEL => {
            out.push(s.clone())
        }
        serde_json::Value::Array(items) => items.iter().for_each(|i| strings(i, out)),
        serde_json::Value::Object(m) => m.values().for_each(|i| strings(i, out)),
        _ => {}
    }
}

/// Add to `out` the values `state` holds under the saved marks `keys`, but `id`.
// The provider's identifier is not a secret of the configuration: 0.5.0 pre-releases saved a
// mark on it while it was unknown, and its value (random_password's is "none") would mask
// every value containing it.
// shortcut: an `id` the provider schema marks sensitive does not mask other values showing
// it; take `id` back if a provider ever marks it sensitive.
pub fn masked_strings(keys: &[String], state: &serde_json::Value, out: &mut Vec<String>) {
    if keys.iter().all(|k| k == "id") {
        return;
    }
    // A dynamic value written with its type: its value, not the type's words.
    let mut state = state.clone();
    crate::cty::json::strip_wrappers(&mut state);
    for k in keys.iter().filter(|k| *k != "id") {
        if let Some(v) = crate::cty::path::marked_value(&state, k) {
            strings(v, out);
        }
    }
}

impl ResourceEngine {
    /// The type and schema marks of every resource's and data source's states (see
    /// `EvalScope::types`), for evaluating outputs after an apply as plan evaluated them.
    pub async fn state_types(&self, workspace: &WorkspaceConfig) -> HashMap<String, StateType> {
        self.state_types_of(workspace, &build_provider_map(workspace))
            .await
    }

    /// The type and schema marks of every resource's and data source's states, by base
    /// address (see `EvalScope::types`).
    async fn state_types_of(
        &self,
        workspace: &WorkspaceConfig,
        provider_map: &HashMap<String, String>,
    ) -> HashMap<String, StateType> {
        let mut types = HashMap::new();
        let providers = resource_graph::ModuleProviders::new(workspace, provider_map).ok();
        for (path, ws) in config_tree(workspace) {
            let configs = ws.resources.iter().map(|r| (r, false));
            for (r, data) in
                configs.chain(ws.data_sources.iter().chain(scoped(ws)).map(|d| (d, true)))
            {
                let source = match (path.as_str(), &providers) {
                    ("", _) => resource_graph::resolve_provider_source(r, provider_map),
                    (p, Some(providers)) => match providers.resolve(p, r) {
                        Ok(s) => s,
                        Err(_) => continue,
                    },
                    (_, None) => continue,
                };
                let pm = &self.provider_manager;
                let prefix = match path.as_str() {
                    "" => String::new(),
                    p => format!("{p}."),
                };
                let (base, schema) = match data {
                    true => (
                        format!("{prefix}data.{}.{}", r.resource_type, r.name),
                        pm.get_data_source_schema(&source, &r.resource_type).await,
                    ),
                    false => (
                        format!("{prefix}{}.{}", r.resource_type, r.name),
                        pm.get_resource_schema(&source, &r.resource_type).await,
                    ),
                };
                let keys = schema
                    .ok()
                    .flatten()
                    .as_deref()
                    .map(schema_sensitive_keys)
                    .unwrap_or_default();
                let ty = match data {
                    true => pm.data_source_type(&source, &r.resource_type).await,
                    false => pm.resource_type(&source, &r.resource_type).await,
                };
                // Without a type the states keep their JSON's, but the schema's marks still apply.
                if ty.is_ok() || !keys.is_empty() {
                    types.insert(
                        base,
                        StateType {
                            ty: ty.unwrap_or(crate::cty::Type::Dynamic),
                            sensitive: keys,
                        },
                    );
                }
            }
        }
        types
    }
}

/// The values of the sensitive attributes saved in `rows`: evaluation errors must not show them.
pub fn row_secrets(rows: &[crate::state::models::ResourceState]) -> Vec<String> {
    let mut out = Vec::new();
    for r in rows {
        if let Ok(state) = serde_json::from_str::<serde_json::Value>(&r.attributes_json) {
            masked_strings(&r.sensitive_attrs, &state, &mut out);
        }
    }
    out
}

/// Fails with OpenTofu's "Output refers to sensitive values" when `value`, the value of the
/// root output `out` not declared `sensitive`, holds a mark anywhere.
pub fn refuse_sensitive_output(
    out: &crate::config::types::OutputConfig,
    value: &Value,
) -> Result<()> {
    // A root output is never ephemeral (refused at load): its value is stored.
    if value.has_mark(crate::cty::Marks::EPHEMERAL) {
        anyhow::bail!(
            "output \"{}\": Output does not allow ephemeral value: The value that was generated \
             for the output is ephemeral, but it is not configured to allow one.",
            out.name
        );
    }
    if out.sensitive || !value.has_marks() {
        return Ok(());
    }
    anyhow::bail!(
        "output \"{}\": Output refers to sensitive values\n\n\
         To reduce the risk of accidentally exporting sensitive data that was intended to be \
         only internal, Oxid requires that any root module output containing sensitive data be \
         explicitly marked as sensitive, to confirm your intent.\n\n\
         If you do intend to export this data, annotate the output value as sensitive by \
         adding the following argument:\n    sensitive = true",
        out.name
    )
}

/// Whether new saved marks `new` (in [`marked_parts`]' form) only make `old` precise: every
/// old mark covers, or lies inside, a new one, and every new one an old one, so no marked part
/// becomes unmarked as a whole and nothing unmarked becomes marked (`triggers` to
/// `triggers["a"]`, or `input` to `input` and `input[1]`: marks rows written by an earlier
/// version folded or widened). Anything else changes what is sensitive: an update.
fn marks_only_precise(
    old: &std::collections::HashSet<String>,
    new: &std::collections::HashSet<String>,
) -> bool {
    let path = |m: &String| crate::cty::Path::from_mark_text(m).0;
    let (old, new): (Vec<_>, Vec<_>) = (
        old.iter().map(path).collect(),
        new.iter().map(path).collect(),
    );
    let covered = |a: &[Vec<crate::cty::Step>], b: &[Vec<crate::cty::Step>]| {
        a.iter()
            .all(|x| b.iter().any(|y| y.starts_with(x) || x.starts_with(y)))
    };
    covered(&old, &new) && covered(&new, &old)
}

/// The saved marks `marks` as they mark `state` (with its schema's), as saved marks: two
/// lists that mark the same parts give the same paths. Without a state, `marks` sorted.
fn marked_parts(
    scope: &EvalScope,
    address: &str,
    state: Option<&serde_json::Value>,
    marks: &[String],
) -> Vec<String> {
    let mut out: Vec<String> = match state {
        Some(state) => (scope
            .state_value(address, state, marks)
            .marked_paths()
            .iter())
        .filter_map(|(p, _)| p.to_mark_text())
        .collect(),
        None => marks.to_vec(),
    };
    out.sort();
    out.dedup();
    out
}

/// A data source's object before it is read: `unplanned` (each attribute unknown, marked as
/// its schema marks it) with what `configured` sets, converted to the attribute's type where it
/// converts, with its marks. What the configuration leaves out stays unknown only for a computed
/// attribute of `schema` (OpenTofu's `PlannedUnknownObject`: ProposedNew against an unknown
/// prior); see [`planned_attr`].
fn planned_data_object(
    unplanned: Value,
    configured: &Value,
    schema: Option<&serde_json::Value>,
) -> Value {
    let (Value::Object(attrs), marks) = unplanned.clone().unmark() else {
        return unplanned;
    };
    let block = schema.and_then(|s| s.get("block"));
    let attrs = attrs
        .iter()
        .map(|(k, u)| {
            let (inner, own) = u.clone().unmark();
            let v = planned_attr(block, k, &inner.ty(), configured, true).unwrap_or(inner);
            (k.clone(), v.mark(own))
        })
        .collect();
    Value::object(attrs).mark(marks)
}

/// ProposedNew for the attribute or block `name` (of type `ty`) of the schema `block`, whose
/// configured object is `configured`, against a prior that is unknown (`unknown_prior`) or null.
/// A computed attribute the configuration leaves null takes the prior (`None` for unknown); any
/// other attribute is the configuration's, null if unset; an absent list, set or map block is
/// empty and an absent single block null. Elements of a list or single block are planned against
/// the same prior; those of a set or map block as configured, computed attributes null
/// (OpenTofu correlates them with prior elements, and an unknown prior has none). `None` also
/// when the schema does not know `name`.
fn planned_attr(
    block: Option<&serde_json::Value>,
    name: &str,
    ty: &crate::cty::Type,
    configured: &Value,
    unknown_prior: bool,
) -> Option<Value> {
    use crate::cty::Type;
    use serde_json::Value as J;
    let find = |key: &str, field: &str| {
        (block.and_then(|b| b.get(key)).and_then(J::as_array))
            .and_then(|items| items.iter().find(|i| i.get(field) == Some(&J::from(name))))
    };
    let config = configured.get_attr(name).ok().filter(|c| !c.is_null());
    if let Some(bt) = find("block_types", "type_name") {
        let nesting = bt.get("nesting").and_then(J::as_i64).unwrap_or_default();
        let Some(c) = config else {
            return match (nesting, ty) {
                (2, Type::List(e)) => Value::list((**e).clone(), vec![]).ok(),
                (3, Type::Set(e)) => Value::set((**e).clone(), vec![]).ok(),
                (4, Type::Map(e)) => Value::map((**e).clone(), BTreeMap::new()).ok(),
                (1, ty) => Some(Value::null(ty.clone())),
                // shortcut: an absent group block (nesting 5) stays unknown; OpenTofu plans
                // its empty object's attributes. Upgrade when a data source with one shows up.
                _ => None,
            };
        };
        let nested = bt.get("block");
        let (c, marks) = c.unmark();
        // One block: every attribute of its type planned, against a prior unknown or null.
        let object = |ety: &Type, e: &Value, unknown_prior: bool| {
            let (e, m) = e.clone().unmark();
            let Type::Object(o) = ety else {
                return crate::cty::convert(&e, ety).unwrap_or(e).mark(m);
            };
            // A null or unknown element takes the prior (OpenTofu's `proposedNew`).
            if !e.is_known() || (e.is_null() && unknown_prior) {
                return Value::unknown(ety.clone()).mark(m);
            }
            if e.is_null() {
                return Value::null(ety.clone()).mark(m);
            }
            let attrs = (o.attrs.iter()).map(|(k, aty)| {
                let v = planned_attr(nested, k, aty, &e, unknown_prior)
                    .unwrap_or_else(|| Value::unknown(aty.clone()));
                (k.clone(), v)
            });
            Value::object(attrs.collect()).mark(m)
        };
        // A list or set block written once is a bare object in a configuration: one element.
        let items: Option<Vec<Value>> = match &c {
            Value::List(_, items) | Value::Set(_, items) | Value::Tuple(items) => {
                Some(items.to_vec())
            }
            Value::Object(_) => Some(vec![c.clone()]),
            _ => None,
        };
        let planned = match (nesting, ty, items) {
            (2, Type::List(e), Some(items)) => {
                let items = items.iter().map(|x| object(e, x, unknown_prior));
                Value::list((**e).clone(), items.collect()).ok()
            }
            (3, Type::Set(e), Some(items)) => {
                let items = items.iter().map(|x| object(e, x, false));
                Value::set((**e).clone(), items.collect()).ok()
            }
            (4, Type::Map(e), _) => match &c {
                Value::Map(_, items) | Value::Object(items) => {
                    let items = items.iter().map(|(k, x)| (k.clone(), object(e, x, false)));
                    Value::map((**e).clone(), items.collect()).ok()
                }
                _ => None,
            },
            // A `dynamic` block (or `.tf.json` list) gives a single block as a tuple of one,
            // or none.
            (1 | 5, ty @ Type::Object(_), Some(items)) if items.len() <= 1 => Some(
                (items.first())
                    .map_or_else(|| Value::null(ty.clone()), |x| object(ty, x, unknown_prior)),
            ),
            _ => None,
        };
        return Some(
            planned
                .unwrap_or_else(|| crate::cty::convert(&c, ty).unwrap_or(c))
                .mark(marks),
        );
    }
    let attr = find("attributes", "name");
    match config {
        // shortcut: a configured protocol 6 nested attribute (`nested_type`) is taken as
        // configured; OpenTofu also makes its computed nested attributes left null unknown.
        // Upgrade when a data source with one shows up in a plan diff.
        Some(c) => Some(crate::cty::convert(&c, ty).unwrap_or(c)),
        None => match attr? {
            a if a.get("computed").and_then(J::as_bool) == Some(true) => {
                (!unknown_prior).then(|| Value::null(ty.clone()))
            }
            _ => Some(Value::null(ty.clone())),
        },
    }
}

/// The marks of a planned or applied object besides its schema's: those its configuration
/// value carries (`configured`), but under an attribute `ignore_changes` keeps from the prior
/// object (`kept`: the stored prior object, when the planned one keeps its values) that
/// object's stored marks, as OpenTofu keeps the prior value with its marks.
fn own_marks(
    configured: &[String],
    kept: Option<&StoredInstance>,
    ignore: &[String],
) -> Vec<String> {
    let ignored = |m: &String| {
        let top = crate::cty::path::path_steps(m).0;
        ignore.iter().any(|i| i == "all" || i == top)
    };
    // Under a path (`a[0].b`) the configuration's marks and the kept ones both stay: more
    // marks, never fewer.
    let in_path = |m: &String| {
        let top = crate::cty::path::path_steps(m).0;
        (ignore.iter().filter(|i| i.contains(['.', '['])))
            .any(|i| i.split(['.', '[']).next() == Some(top))
    };
    let mut out: Vec<String> = match kept {
        Some(prior) => (configured.iter().filter(|m| !ignored(m)))
            .chain(
                prior
                    .sensitive_attrs
                    .iter()
                    .filter(|m| ignored(m) || in_path(m)),
            )
            .cloned()
            .collect(),
        None => configured.to_vec(),
    };
    out.sort();
    out.dedup();
    out
}

/// Marks for the value only, never saved: every part inside an attribute `ignore_changes`
/// keeps from a stored object (its saved marks `marks`, its state `state`) whose saved mark is
/// the whole attribute. Rows saved before design 0003's step 5 folded the marks inside a marked
/// value into the whole one (`sensitive(["p", var.pw])` saved as `input` alone), and a row
/// cannot tell its version, so its parts stay marked under `nonsensitive`, as `Marks` kept
/// them. Not saved, so rows this version writes plan no update for them; every reader of a
/// kept value (plan, apply, `store_outputs`) adds them.
pub fn kept_parts(marks: &[String], state: &serde_json::Value, ignore: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for m in marks {
        let (top, steps) = crate::cty::path::path_steps(m);
        if steps.is_none_or(|s| s.is_empty()) && ignore.iter().any(|i| i == "all" || i == top) {
            if let Some(v) = state.get(top) {
                leaf_marks(v, top, &mut out);
            }
        }
    }
    out
}

/// Adds the saved-mark paths of every part inside `v` (at `path`).
fn leaf_marks(v: &serde_json::Value, path: &str, out: &mut Vec<String>) {
    // A dynamic value (written with its type) by its value's parts.
    let v = crate::cty::json::wrapped_json(v).map_or(v, |(_, inner)| inner);
    let mut each = |step: String, v: &serde_json::Value| {
        let p = format!("{path}[{step}]");
        leaf_marks(v, &p, out);
        out.push(p);
    };
    match v {
        serde_json::Value::Array(items) => items
            .iter()
            .enumerate()
            .for_each(|(i, v)| each(i.to_string(), v)),
        serde_json::Value::Object(m) => m
            .iter()
            .for_each(|(k, v)| each(serde_json::Value::from(k.as_str()).to_string(), v)),
        _ => {}
    }
}

/// The values of stored sensitive attributes: evaluation errors must not show them.
fn stored_secrets(stored: &HashMap<String, StoredInstance>) -> Vec<String> {
    let mut out = Vec::new();
    for s in stored.values() {
        masked_strings(&s.sensitive_attrs, &s.state, &mut out);
    }
    out
}

/// What history shows (and, from 0.5.0, stores) for a sensitive value.
pub const SENSITIVE_VALUE: &str = "(sensitive value)";

/// `state` as history shows it: what `marks` point to, and strings showing one of `secrets`,
/// replaced by [`SENSITIVE_VALUE`]. `id` is kept: the object's identifier, needed to find a
/// deposed object (see [`masked_strings`] for why it is not a secret).
pub fn history_masked(
    state: &serde_json::Value,
    marks: &[String],
    secrets: &Secrets,
) -> serde_json::Value {
    let mut keys: Vec<String> = marks.iter().filter(|k| *k != "id").cloned().collect();
    for (k, v) in state.as_object().into_iter().flatten() {
        if k != "id" {
            revealing(v, k, secrets, &mut keys);
        }
    }
    let mut shown = state.clone();
    crate::cty::path::mask(&mut shown, &keys, &serde_json::Value::from(SENSITIVE_VALUE));
    shown
}

/// For drift output: the value at `attr` (`key`, or `key.sub` inside a map) of `state` as
/// history shows it, when masking changes it (it shows a sensitive value).
pub fn masked_at(
    state: &serde_json::Value,
    attr: &str,
    marks: &[String],
    secrets: &Secrets,
) -> Option<serde_json::Value> {
    let at = |v: &serde_json::Value| -> Option<serde_json::Value> {
        let (key, sub) = match attr.split_once('.') {
            Some((key, sub)) => (key, Some(sub)),
            None => (attr, None),
        };
        let v = v.get(key)?;
        match sub {
            // A map masked whole is a string: shown for each of its keys.
            Some(sub) if v.is_object() => v.get(sub).cloned(),
            _ => Some(v.clone()),
        }
    };
    let shown = at(&history_masked(state, marks, secrets))?;
    (Some(&shown) != at(state).as_ref()).then_some(shown)
}

/// `state` as stored in `resource_history`: masked by `marks`, and values showing a marked
/// value, so history holds no secret even once the resource and its marks are gone from state.
pub fn history_attributes(state: &serde_json::Value, marks: &[String]) -> Result<String> {
    let own = own_secrets(state, marks)?;
    Ok(serde_json::to_string(&history_masked(state, marks, &own))?)
}

/// The values `state` holds under the saved marks `marks`, to find the copies a provider makes
/// of them (`terraform_data.output`): its strings, and its numbers and booleans.
pub fn own_secrets(state: &serde_json::Value, marks: &[String]) -> Result<Secrets> {
    secrets_of(state, marks, false)
}

/// [`own_secrets`], with `keys`: a marked map's keys too (a copy of the map shows them). Only
/// for `oxid query`'s masking: history is stored without them, so a key word (`password`)
/// does not mask every stored value containing it.
fn secrets_of(state: &serde_json::Value, marks: &[String], keys: bool) -> Result<Secrets> {
    let mut strings = Vec::new();
    masked_strings(marks, state, &mut strings);
    let mut plain = state.clone();
    crate::cty::json::strip_wrappers(&mut plain);
    let marked: Vec<&serde_json::Value> = (marks.iter().filter(|k| *k != "id"))
        .filter_map(|k| crate::cty::path::marked_value(&plain, k))
        .collect();
    if keys {
        marked.iter().for_each(|v| object_keys(v, &mut strings));
    }
    let mut found = Vec::new();
    marked.iter().for_each(|v| scalars(v, &mut found));
    // A number or boolean shows in a string too (`"port-${nonsensitive(var.n)}"`): as its text,
    // matched as a string secret is.
    strings.extend(found.iter().map(scalar_text));
    let mut secrets = Secrets::new(&strings)?;
    secrets.scalars = found;
    Ok(secrets)
}

/// Whether an object key in `v`, at any depth, shows one of `secrets`.
fn key_reveals(v: &serde_json::Value, secrets: &Secrets) -> bool {
    match v {
        serde_json::Value::Array(items) => items.iter().any(|i| key_reveals(i, secrets)),
        serde_json::Value::Object(m) => m
            .iter()
            .any(|(k, v)| reveals(&k.as_str().into(), secrets) || key_reveals(v, secrets)),
        _ => false,
    }
}

/// The object keys in `v`, at every depth.
fn object_keys(v: &serde_json::Value, out: &mut Vec<String>) {
    match v {
        serde_json::Value::Array(items) => items.iter().for_each(|i| object_keys(i, out)),
        serde_json::Value::Object(m) => {
            out.extend(m.keys().filter(|k| !k.is_empty()).cloned());
            m.values().for_each(|i| object_keys(i, out));
        }
        _ => {}
    }
}

/// The number and boolean leaves of `v`.
/// A number or boolean as cty prints it in a string: a whole number without a fraction or an
/// exponent (`48213.0` and `4.8213e4` are `48213`), others in decimal.
fn scalar_text(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::Number(n) => match (n.as_i64(), n.as_u64(), n.as_f64()) {
            (Some(i), _, _) => i.to_string(),
            (_, Some(u), _) => u.to_string(),
            (_, _, Some(f)) if f.fract() == 0.0 && f.abs() < 1e15 => (f as i64).to_string(),
            (_, _, Some(f)) => f.to_string(),
            _ => n.to_string(),
        },
        v => v.to_string(),
    }
}

/// Whether two numbers are the same value, however written (`48213`, `48213.0`).
fn same_number(a: &serde_json::Number, b: &serde_json::Number) -> bool {
    a == b || a.as_f64().zip(b.as_f64()).is_some_and(|(x, y)| x == y)
}

fn scalars(v: &serde_json::Value, out: &mut Vec<serde_json::Value>) {
    match v {
        serde_json::Value::Number(_) | serde_json::Value::Bool(_) => out.push(v.clone()),
        serde_json::Value::Array(items) => items.iter().for_each(|i| scalars(i, out)),
        serde_json::Value::Object(m) => m.values().for_each(|i| scalars(i, out)),
        _ => {}
    }
}

/// What `oxid query` shows of `attrs` (a JSON object): plain JSON (each dynamic value without
/// its type wrapper, as `show -json` gives it), with what each mark in `marks` points to, and
/// each value outside `id` showing a value `source` holds under `source_marks` (see
/// [`own_secrets`]), read [`SENSITIVE_VALUE`]. A mark whose path is not there masks its whole
/// top-level attribute. `None` (shown as NULL) when `attrs` is not an object.
pub fn query_redacted(
    attrs: &serde_json::Value,
    marks: &[String],
    source: &serde_json::Value,
    source_marks: &[String],
) -> Result<Option<serde_json::Value>> {
    if !attrs.is_object() {
        return Ok(None);
    }
    let mut shown = attrs.clone();
    crate::cty::json::strip_wrappers(&mut shown);
    let mut paths = marks.to_vec();
    let secrets = secrets_of(source, source_marks, true)?;
    if !secrets.is_empty() {
        for (k, v) in shown.as_object().into_iter().flatten() {
            match k != "id" && key_reveals(v, &secrets) {
                // A key cannot be masked alone: its whole attribute is.
                true => paths.push(k.clone()),
                false if k != "id" => revealing(v, k, &secrets, &mut paths),
                false => {}
            }
        }
    }
    crate::cty::path::mask(&mut shown, &paths, &SENSITIVE_VALUE.into());
    Ok(Some(shown))
}

/// Whether a run by oxid `version` stored history with copies of secrets masked (0.11.1 on;
/// a pre-release of 0.11.1, an unknown version or no run counts as before).
pub fn masks_copies(version: Option<&str>) -> bool {
    let Some(v) = version else { return false };
    let (base, pre) = v.split_once('-').map_or((v, false), |(b, _)| (b, true));
    let parts: Option<Vec<u64>> = base.split('.').map(|p| p.parse().ok()).collect();
    match parts.as_deref() {
        Some([a, b, c]) => (*a, *b, *c) > (0, 11, 1) || ((*a, *b, *c) == (0, 11, 1) && !pre),
        _ => false,
    }
}

/// Secret values to mask, matched in one pass however many there are: a string shows one when
/// it equals it or, for secrets of 4+ characters, contains it, also as JSON escapes it (a copy
/// inside a JSON document); a number or boolean when it equals one of `scalars` (numbers by
/// value) or its text shows a string secret. Number and boolean secrets are string secrets too,
/// as their text ([`scalar_text`]), under the same 4-character rule.
pub struct Secrets {
    exact: std::collections::HashSet<String>,
    contained: Option<aho_corasick::AhoCorasick>,
    scalars: Vec<serde_json::Value>,
}

impl Secrets {
    pub fn new(secrets: &[String]) -> Result<Self> {
        let escaped = secrets.iter().filter_map(|s| {
            let json = serde_json::to_string(s).ok()?;
            let inner = &json[1..json.len() - 1];
            (inner != s).then(|| inner.to_string())
        });
        let all: Vec<String> = secrets.iter().cloned().chain(escaped).collect();
        let long: Vec<&String> = all.iter().filter(|s| s.chars().count() >= 4).collect();
        Ok(Self {
            contained: match long.is_empty() {
                true => None,
                false => Some(
                    aho_corasick::AhoCorasick::new(long)
                        .context("too many sensitive values to mask")?,
                ),
            },
            exact: all.into_iter().collect(),
            scalars: Vec::new(),
        })
    }

    pub fn is_empty(&self) -> bool {
        self.exact.is_empty() && self.scalars.is_empty()
    }
}

/// Whether `value` shows one of `secrets`. Only a display safety net (marks come from
/// values): a secret changed on the way (e.g. base64encode) is not found.
pub fn reveals(value: &serde_json::Value, secrets: &Secrets) -> bool {
    match value {
        serde_json::Value::String(s) => {
            secrets.exact.contains(s) || secrets.contained.as_ref().is_some_and(|a| a.is_match(s))
        }
        serde_json::Value::Array(items) => items.iter().any(|v| reveals(v, secrets)),
        serde_json::Value::Object(m) => m.values().any(|v| reveals(v, secrets)),
        // A number equal to one, or whose text shows a secret (a string of digits).
        serde_json::Value::Number(n) => {
            secrets
                .scalars
                .iter()
                .any(|s| s.as_number().is_some_and(|s| same_number(s, n)))
                || reveals(&scalar_text(value).into(), secrets)
        }
        v @ serde_json::Value::Bool(_) => {
            secrets.scalars.contains(v) || reveals(&scalar_text(v).into(), secrets)
        }
        serde_json::Value::Null => false,
    }
}

/// Values to mask, as saved marks: `marks` (e.g. those the schema marks sensitive, where a
/// block or nested attribute with any sensitive part counts whole) and the strings of
/// `states` showing a secret.
fn sensitive_attrs(
    marks: &[String],
    states: &[&Option<serde_json::Value>],
    secrets: &Secrets,
) -> Vec<String> {
    let mut keys = marks.to_vec();
    // Without secrets there is nothing to look for (no-op plans of many resources).
    if !secrets.is_empty() {
        for state in states.iter().copied().flatten() {
            for (k, v) in state.as_object().into_iter().flatten() {
                revealing(v, k, secrets, &mut keys);
            }
        }
    }
    keys.sort();
    keys.dedup();
    keys
}

/// Adds the paths (saved-mark form, from `path`) of the strings in `value` showing a secret.
pub fn revealing(value: &serde_json::Value, path: &str, secrets: &Secrets, out: &mut Vec<String>) {
    // A dynamic value written with its type: its paths are the value's.
    if let Some((_, inner)) = crate::cty::json::wrapped_json(value) {
        return revealing(inner, path, secrets, out);
    }
    match value {
        serde_json::Value::Array(items) => {
            for (i, v) in items.iter().enumerate() {
                revealing(v, &format!("{path}[{i}]"), secrets, out);
            }
        }
        serde_json::Value::Object(m) => {
            for (k, v) in m {
                let step = serde_json::Value::from(k.as_str());
                revealing(v, &format!("{path}[{step}]"), secrets, out);
            }
        }
        v if reveals(v, secrets) => out.push(path.to_string()),
        _ => {}
    }
}

fn schema_items<'a>(
    block: &'a serde_json::Value,
    key: &str,
) -> impl Iterator<Item = &'a serde_json::Value> {
    block
        .get(key)
        .and_then(|v| v.as_array())
        .into_iter()
        .flatten()
}

fn schema_flag(a: &serde_json::Value) -> bool {
    a.get("sensitive").and_then(|v| v.as_bool()) == Some(true)
}

fn attr_sensitive(a: &serde_json::Value) -> bool {
    schema_flag(a) || a.get("nested_type").is_some_and(block_sensitive)
}

fn block_sensitive(block: &serde_json::Value) -> bool {
    schema_items(block, "attributes").any(attr_sensitive)
        || schema_items(block, "block_types").any(|bt| bt.get("block").is_some_and(block_sensitive))
}

/// The sensitive nested blocks and nested attributes of `block` with a sensitive part (not
/// sensitive whole): (name, nested block or object type, nesting).
fn sensitive_nested(
    block: &serde_json::Value,
) -> impl Iterator<Item = (&str, &serde_json::Value, i64)> {
    let nesting = |n: &serde_json::Value| n.get("nesting").and_then(|n| n.as_i64()).unwrap_or(1);
    let attrs = schema_items(block, "attributes")
        .filter(|a| !schema_flag(a))
        .filter_map(move |a| Some((a.get("name")?.as_str()?, a.get("nested_type")?)))
        .map(move |(name, nt)| (name, nt, nesting(nt)));
    let blocks = schema_items(block, "block_types").filter_map(move |bt| {
        Some((
            bt.get("type_name")?.as_str()?,
            bt.get("block")?,
            nesting(bt),
        ))
    });
    attrs.chain(blocks).filter(|(_, b, _)| block_sensitive(b))
}

/// For display: the top-level blocks and nested attributes that [`schema_sensitive_keys`]
/// counts whole only because a part of them is sensitive, and the saved-mark paths of those
/// parts in each of `states`, so that a plan masks only them, as Terraform does.
pub fn schema_sensitive_parts(
    schema: &serde_json::Value,
    states: &[&Option<serde_json::Value>],
) -> (Vec<String>, Vec<String>) {
    // `nesting` as tfplugin5/6 number it: 2 list, 3 set, 4 map; otherwise a single object.
    fn nested(
        block: &serde_json::Value,
        nesting: i64,
        v: &serde_json::Value,
        path: &str,
        out: &mut Vec<String>,
    ) {
        match (nesting, v) {
            (2 | 3, serde_json::Value::Array(items)) => {
                for (i, e) in items.iter().enumerate() {
                    parts(block, e, &format!("{path}[{i}]"), out);
                }
            }
            (4, serde_json::Value::Object(m)) => {
                for (k, e) in m {
                    let step = serde_json::Value::from(k.as_str());
                    parts(block, e, &format!("{path}[{step}]"), out);
                }
            }
            _ => parts(block, v, path, out),
        }
    }
    fn parts(block: &serde_json::Value, v: &serde_json::Value, path: &str, out: &mut Vec<String>) {
        let Some(obj) = v.as_object() else {
            return;
        };
        for a in schema_items(block, "attributes").filter(|a| schema_flag(a)) {
            if let Some(name) = a.get("name").and_then(|n| n.as_str()) {
                if obj.contains_key(name) {
                    out.push(format!("{path}[{}]", serde_json::Value::from(name)));
                }
            }
        }
        for (name, b, nesting) in sensitive_nested(block) {
            if let Some(v) = obj.get(name) {
                let step = serde_json::Value::from(name);
                nested(b, nesting, v, &format!("{path}[{step}]"), out);
            }
        }
    }
    let (mut keys, mut paths) = (Vec::new(), Vec::new());
    let Some(block) = schema.get("block") else {
        return (keys, paths);
    };
    for (name, b, nesting) in sensitive_nested(block) {
        keys.push(name.to_string());
        for state in states.iter().copied().flatten() {
            if let Some(v) = state.get(name) {
                nested(b, nesting, v, name, &mut paths);
            }
        }
    }
    paths.sort();
    paths.dedup();
    (keys, paths)
}

/// The marks `state export` writes for a resource: the `stored` ones (less the schema's
/// top-level keys, written below), those the configuration gives (`configured`), and those its provider `schema` gives, a block's sensitive attributes each
/// by its own path, as OpenTofu 1.11 saves them: without them its `plan -refresh=false`
/// plans an update. (Terraform 1.5 saves none and plans a marks-only update instead.)
pub fn export_marks(
    schema: &serde_json::Value,
    attributes: &Option<serde_json::Value>,
    configured: Option<Vec<String>>,
    stored: &[String],
) -> Vec<String> {
    let keys = schema_sensitive_keys(schema);
    // A stored mark inside a block (`attached_disk[0]["source"]`, from the configuration) is
    // kept: only the schema's own whole-block and attribute marks are replaced below.
    // The stored marks are the record (a value `ignore_changes` kept has its marks only
    // there): what the configuration marks is added, never fewer marks than are stored.
    let mut out: Vec<String> = stored
        .iter()
        .filter(|m| !keys.contains(m))
        .cloned()
        .collect();
    out.extend(configured.unwrap_or_default());
    let (nested, parts) = schema_sensitive_parts(schema, &[attributes]);
    out.extend(keys.into_iter().filter(|k| !nested.contains(k)));
    out.extend(parts);
    out.sort();
    out.dedup();
    out
}

/// The marks each configured instance's configuration value carries, by address (design
/// 0003, 7.4): what OpenTofu saves with an object besides its schema's. Each configuration is
/// evaluated as plan evaluates it, without providers: references read the stored `rows`
/// (typed and marked by `schemas`, provider schemas by base address, and as stored), and
/// anything not in state is unknown (marks travel on unknowns too). An instance whose
/// configuration fails to evaluate is an error.
pub fn configured_marks_of(
    workspace: &WorkspaceConfig,
    var_values: &HashMap<String, Value>,
    rows: &[crate::state::models::ResourceState],
    schemas: &HashMap<String, Arc<serde_json::Value>>,
) -> Result<HashMap<String, Vec<String>>> {
    let built = resource_graph::build_graph(
        workspace,
        &build_provider_map(workspace),
        var_values,
        resource_graph::Expansion::State(
            &rows.iter().map(|r| r.address.clone()).collect::<Vec<_>>(),
        ),
        false,
    )?;
    let graph = &built.graph;
    let types = schemas
        .iter()
        .map(|(base, schema)| {
            let ty = schema.get("block").map(crate::cty::Type::implied_by_block);
            let ty = ty.and_then(Result::ok).unwrap_or(crate::cty::Type::Dynamic);
            let sensitive = schema_sensitive_keys(schema);
            (
                super::eval::type_key(base).into_owned(),
                StateType { ty, sensitive },
            )
        })
        .collect();
    let scopes = NodeScopes::new(
        EvalScope::from_workspace(workspace)
            .with_graph(graph)
            .with_secrets(row_secrets(rows))
            .with_types(types),
        &built.scopes,
    );
    let scope = scopes.root();
    let states: Arc<DashMap<String, Value>> = Arc::new(DashMap::new());
    for r in rows {
        if let Ok(attrs) = serde_json::from_str::<serde_json::Value>(&r.attributes_json) {
            let state = scope.state_value(&r.address, &attrs, &r.sensitive_attrs);
            states.insert(r.address.clone(), state);
        }
    }
    let mut out = HashMap::new();
    for node in graph.node_weights() {
        let (DagNode::Resource {
            address, config, ..
        }
        | DagNode::DataSource {
            address, config, ..
        }) = node
        else {
            continue;
        };
        let ctx = scopes.context(var_values, &states, node);
        let value = attributes_to_value(&config.attributes, &ctx)
            .with_context(|| format!("{address}: invalid configuration"))?;
        // Under an attribute `ignore_changes` keeps, the stored object's value and marks stay
        // (the export adds the stored marks), not the configuration's.
        let ignore = &config.lifecycle.ignore_changes;
        let kept = |m: &String| {
            let top = crate::cty::path::path_steps(m).0;
            states.contains_key(address) && ignore.iter().any(|i| i == "all" || i == top)
        };
        let mut marks: Vec<String> = (value.marked_paths().iter())
            .filter_map(|(p, _)| p.to_mark_text())
            .filter(|m| !kept(m))
            .collect();
        marks.sort();
        out.insert(address.clone(), marks);
    }
    Ok(out)
}

/// Top-level attributes a resource schema marks sensitive; a block or nested attribute with
/// any sensitive part counts whole.
pub fn schema_sensitive_keys(schema: &serde_json::Value) -> Vec<String> {
    let items = schema_items;
    let mut keys: Vec<String> = Vec::new();
    if let Some(block) = schema.get("block") {
        for a in items(block, "attributes").filter(|a| attr_sensitive(a)) {
            keys.extend(a.get("name").and_then(|n| n.as_str()).map(String::from));
        }
        for bt in items(block, "block_types") {
            if bt.get("block").is_some_and(block_sensitive) {
                keys.extend(
                    bt.get("type_name")
                        .and_then(|n| n.as_str())
                        .map(String::from),
                );
            }
        }
    }
    keys
}

/// Refuse arguments and nested blocks that the resource or data source schema does not define,
/// as Terraform does ("Unsupported argument" / "Unsupported block type"). Meta-arguments
/// (count, for_each, provider, depends_on, lifecycle) never reach the config map.
/// `block_paths` names the keys written as blocks (see `ResourceConfig::block_paths`).
pub fn check_config_against_schema(
    address: &str,
    config: &serde_json::Value,
    block_paths: &HashSet<String>,
    schema: &serde_json::Value,
) -> Result<()> {
    fn names<'a>(
        block: &'a serde_json::Value,
        key: &str,
        field: &str,
    ) -> Vec<(&'a str, &'a serde_json::Value)> {
        block
            .get(key)
            .and_then(|a| a.as_array())
            .into_iter()
            .flatten()
            .filter_map(|i| Some((i.get(field)?.as_str()?, i)))
            .collect()
    }
    fn check(
        address: &str,
        block_paths: &HashSet<String>,
        within: &str,
        config: &serde_json::Value,
        block: &serde_json::Value,
    ) -> Result<()> {
        let Some(obj) = config.as_object() else {
            return Ok(());
        };
        let attrs = names(block, "attributes", "name");
        let blocks = names(block, "block_types", "type_name");
        for (key, value) in obj {
            if attrs.iter().any(|(n, _)| n == key) {
                continue;
            }
            if let Some((_, bt)) = blocks.iter().find(|(n, _)| n == key) {
                let Some(nested) = bt.get("block") else {
                    continue;
                };
                let within = format!("{within}{key}.");
                // nesting MAP (4) is `{ label = { ... } }`
                let is_map = bt.get("nesting").and_then(|n| n.as_i64()) == Some(4);
                match value {
                    serde_json::Value::Array(items) => {
                        for item in items {
                            check(address, block_paths, &within, item, nested)?;
                        }
                    }
                    serde_json::Value::Object(m) if is_map => {
                        for item in m.values() {
                            check(address, block_paths, &within, item, nested)?;
                        }
                    }
                    other => check(address, block_paths, &within, other, nested)?,
                }
                continue;
            }
            if block_paths.contains(&format!("{within}{key}")) {
                anyhow::bail!(
                    "{address}: Unsupported block type: Blocks of type \"{within}{key}\" are not expected here."
                );
            }
            anyhow::bail!(
                "{address}: Unsupported argument: An argument named \"{within}{key}\" is not expected here."
            );
        }
        Ok(())
    }
    match schema.get("block") {
        Some(block) => check(address, block_paths, "", config, block),
        None => Ok(()),
    }
}

/// A stored or upgraded state padded with every schema attribute (null when missing) and
/// nested block (empty when missing), leniently: these values came from providers, and the
/// provider codec decodes them with the schema type. Configuration goes through
/// [`decode_config`] instead.
pub fn build_full_resource_config(
    user_config: &serde_json::Value,
    schema: &serde_json::Value,
) -> serde_json::Value {
    let mut full = serde_json::Map::new();

    if let Some(block) = schema.get("block") {
        populate_block_attributes(&mut full, block, user_config);
    }

    if full.is_empty() {
        return user_config.clone();
    }

    serde_json::Value::Object(full)
}

/// Recursively populate all attributes from a schema block.
fn populate_block_attributes(
    full: &mut serde_json::Map<String, serde_json::Value>,
    block: &serde_json::Value,
    user_config: &serde_json::Value,
) {
    // Add all attributes from schema
    if let Some(attrs) = block.get("attributes").and_then(|a| a.as_array()) {
        for attr in attrs {
            if let Some(name) = attr.get("name").and_then(|n| n.as_str()) {
                let value = user_config
                    .get(name)
                    .cloned()
                    .unwrap_or(serde_json::Value::Null);
                full.insert(name.to_string(), value);
            }
        }
    }

    // Add nested block types with correct defaults based on nesting mode
    // (from tfplugin5.proto): INVALID=0, SINGLE=1, LIST=2, SET=3, MAP=4, GROUP=5
    if let Some(block_types) = block.get("block_types").and_then(|b| b.as_array()) {
        for bt in block_types {
            if let Some(name) = bt.get("type_name").and_then(|n| n.as_str()) {
                let nesting = bt.get("nesting").and_then(|n| n.as_i64()).unwrap_or(2);
                let is_list_or_set = matches!(nesting, 2 | 3); // LIST=2, SET=3
                let nested_block_schema = bt.get("block");

                // Get user value from either full (if it was inserted as an attribute) or user_config
                // A null LIST/SET/MAP block (old state rows) gets the empty default below.
                let user_val = full
                    .remove(name)
                    .filter(|v| !v.is_null())
                    .or_else(|| user_config.get(name).cloned())
                    .filter(|v| !v.is_null());

                if let Some(user_val) = user_val {
                    let val = match (is_list_or_set, &user_val) {
                        // LIST/SET: single object → wrap in array, populate sub-attrs
                        (true, serde_json::Value::Object(_)) => {
                            let populated = populate_nested_object(&user_val, nested_block_schema);
                            serde_json::Value::Array(vec![populated])
                        }
                        // LIST/SET: already an array → populate each element
                        (true, serde_json::Value::Array(arr)) => {
                            let populated: Vec<serde_json::Value> = arr
                                .iter()
                                .map(|item| populate_nested_object(item, nested_block_schema))
                                .collect();
                            serde_json::Value::Array(populated)
                        }
                        // MAP: each labelled block
                        (false, serde_json::Value::Object(m)) if nesting == 4 => {
                            serde_json::Value::Object(
                                m.iter()
                                    .map(|(k, v)| {
                                        (k.clone(), populate_nested_object(v, nested_block_schema))
                                    })
                                    .collect(),
                            )
                        }
                        // SINGLE/GROUP: object → populate sub-attrs
                        (false, serde_json::Value::Object(_)) => {
                            populate_nested_object(&user_val, nested_block_schema)
                        }
                        _ => user_val,
                    };
                    full.insert(name.to_string(), val);
                    continue;
                }

                let default_val = match nesting {
                    1 => serde_json::Value::Null, // SINGLE → null
                    4 => serde_json::json!({}),   // MAP → empty map
                    5 => serde_json::Value::Null, // GROUP → null
                    _ => serde_json::json!([]),   // LIST(2)/SET(3) → empty array
                };
                full.insert(name.to_string(), default_val);
            }
        }
    }
}

/// Recursively populate a nested block object with all schema-defined attributes.
fn populate_nested_object(
    user_obj: &serde_json::Value,
    block_schema: Option<&serde_json::Value>,
) -> serde_json::Value {
    let Some(schema) = block_schema else {
        return user_obj.clone();
    };
    if !user_obj.is_object() {
        return user_obj.clone();
    }
    let mut nested = serde_json::Map::new();
    populate_block_attributes(&mut nested, schema, user_obj);
    if nested.is_empty() {
        return user_obj.clone();
    }
    serde_json::Value::Object(nested)
}

/// The keys of `config` written as blocks, for [`decode_config`]; `None` for `.tf.json`, whose
/// syntax does not tell a block from an attribute.
pub fn written_blocks(config: &crate::config::types::ResourceConfig) -> Option<&HashSet<String>> {
    config
        .source_location
        .as_ref()
        .filter(|l| {
            l.config_type == crate::config::types::ConfigType::Hcl && !l.file.ends_with(".json")
        })
        .map(|_| &config.block_paths)
}

/// The configuration `config` decoded against `schema` (`{"block": ...}`) as OpenTofu decodes
/// a block (its `DecoderSpec`), as oxid's JSON: each attribute converted to its type with cty's
/// conversions (a nested attribute to its spec type, where optional and computed attributes
/// may be left out), every attribute present (null when unset), nested blocks from oxid's
/// block maps (a block written once is a list of one for a list or set block; an unset one is
/// null, empty, or for a group block an empty block). Errors are OpenTofu's ("Inappropriate
/// value for attribute \"x\": a number is required."), masked like provider errors since they
/// may name a map key. Keys the schema does not have are left out (plan refuses them first).
///
/// `blocks` names the keys written as blocks in native syntax (see [`written_blocks`]): a block
/// for an attribute, or an attribute for a block type, is refused, except that OpenTofu's
/// "blocktoattr" fix-up is kept: blocks written for an attribute of type list or set of
/// objects are its elements, their unset attributes null, unless the schema has a type the
/// legacy SDK could not make (`skipFixup`). `None` is JSON syntax (`.tf.json`, and provider
/// blocks, which keep no block paths): an attribute's value is always its value, as OpenTofu
/// prefers there, and a block type takes an object or a list of them.
pub fn decode_config(
    config: &serde_json::Value,
    schema: &serde_json::Value,
    blocks: Option<&HashSet<String>>,
) -> Result<serde_json::Value> {
    match ConfigSpec::new(schema)? {
        Some(spec) => spec.decode(config, None, blocks),
        None => Ok(config.clone()),
    }
}

/// [`decode_config`] with the resource's (`data`: data source's) spec the provider schema
/// caches; the configuration unchanged without one, as without a schema. `typed` is the
/// configuration's value `config` was written from, whose types dynamic attributes keep.
async fn decode_for(
    pm: &ProviderManager,
    source: &str,
    type_name: &str,
    data: bool,
    (config, typed): (&serde_json::Value, Option<&Value>),
    blocks: Option<&HashSet<String>>,
) -> Result<serde_json::Value> {
    match pm.config_spec(source, type_name, data).await? {
        Some(spec) => spec.decode(config, typed, blocks),
        None => Ok(config.clone()),
    }
}

/// A schema block as [`decode_config`] reads it, its types parsed once: `ProviderSchema`
/// keeps one per resource and data source type.
pub struct ConfigSpec {
    root: BlockSpec,
    /// OpenTofu's `skipFixup` for the whole schema
    skip_fixup: bool,
}

struct BlockSpec {
    attrs: Vec<AttrSpec>,
    /// (type name, nesting, block); nesting modes (tfplugin5.proto): SINGLE=1, LIST=2,
    /// SET=3, MAP=4, GROUP=5. A block of another nesting is left out, as OpenTofu does.
    blocks: Vec<(String, i64, BlockSpec)>,
}

struct AttrSpec {
    name: String,
    /// The type configuration converts to (a nested attribute's spec type)
    ty: crate::cty::Type,
    /// The type of the value (without optional attributes)
    implied: crate::cty::Type,
    nested: bool,
}

impl ConfigSpec {
    /// The spec of `schema` (`{"block": ...}`); `None` when it has no block.
    pub fn new(schema: &serde_json::Value) -> Result<Option<ConfigSpec>> {
        let Some(block) = schema.get("block").filter(|b| !b.is_null()) else {
            return Ok(None);
        };
        let root = BlockSpec::new(block)?;
        Ok(Some(ConfigSpec {
            skip_fixup: root.skips_fixup(),
            root,
        }))
    }

    /// The configuration decoded, as [`decode_config`]. `typed`, when given, is the value
    /// `config` was written from (with [`super::eval::to_json`]): attributes are converted from
    /// it, so a dynamic attribute keeps the configuration's type (`tolist`, `toset`, `tomap`),
    /// which the JSON does not hold (design 0002, 4.8).
    pub fn decode(
        &self,
        config: &serde_json::Value,
        typed: Option<&Value>,
        blocks: Option<&HashSet<String>>,
    ) -> Result<serde_json::Value> {
        let decoder = Decoder {
            blocks,
            fixup: blocks.is_some() && !self.skip_fixup,
        };
        decoder
            .block(config, typed, &self.root, "")
            .map_err(|e| anyhow::anyhow!(super::eval::mask_run_secrets(&format!("{e:#}"))))
    }
}

impl BlockSpec {
    fn new(block: &serde_json::Value) -> Result<BlockSpec> {
        let items = |key: &str| {
            block
                .get(key)
                .and_then(|a| a.as_array())
                .into_iter()
                .flatten()
        };
        let mut attrs = Vec::new();
        for attr in items("attributes") {
            let Some(name) = attr.get("name").and_then(|n| n.as_str()) else {
                continue;
            };
            let nested = attr.get("nested_type").filter(|n| !n.is_null());
            let ty = match nested {
                Some(n) => crate::cty::types::nested_attribute_type(n, true),
                None => crate::cty::Type::from_json(
                    attr.get("type").unwrap_or(&serde_json::Value::Null),
                ),
            }
            .with_context(|| format!("invalid provider schema for attribute \"{name}\""))?;
            attrs.push(AttrSpec {
                name: name.to_string(),
                implied: ty.without_optional_attrs_deep(),
                ty,
                nested: nested.is_some(),
            });
        }
        let mut blocks = Vec::new();
        for bt in items("block_types") {
            let Some(name) = bt.get("type_name").and_then(|n| n.as_str()) else {
                continue;
            };
            let Some(nesting @ 1..=5) = bt.get("nesting").and_then(|n| n.as_i64()) else {
                continue;
            };
            let inner = match bt.get("block").filter(|b| !b.is_null()) {
                Some(b) => BlockSpec::new(b)?,
                None => BlockSpec {
                    attrs: Vec::new(),
                    blocks: Vec::new(),
                },
            };
            blocks.push((name.to_string(), nesting, inner));
        }
        Ok(BlockSpec { attrs, blocks })
    }

    /// OpenTofu's `skipFixup`: an attribute anywhere in the block is nested or of a type the
    /// legacy SDK could not make.
    fn skips_fixup(&self) -> bool {
        self.attrs
            .iter()
            .any(|a| a.nested || type_skips_fixup(&a.implied))
            || self.blocks.iter().any(|(_, _, b)| b.skips_fixup())
    }
}

fn type_skips_fixup(ty: &crate::cty::Type) -> bool {
    use crate::cty::Type;
    match ty {
        Type::Tuple(_) | Type::Object(_) => true,
        Type::Map(e) if matches!(**e, Type::Object(_)) => true,
        Type::List(e) | Type::Set(e) | Type::Map(e) => {
            e.element_type().is_some_and(|ee| !ee.is_primitive())
        }
        _ => false,
    }
}

struct Decoder<'a> {
    blocks: Option<&'a HashSet<String>>,
    /// blocktoattr applies (native syntax, and not skipped for the schema)
    fixup: bool,
}

impl Decoder<'_> {
    fn written_as_block(&self, path: &str) -> bool {
        self.blocks.is_some_and(|b| b.contains(path))
    }

    fn block(
        &self,
        config: &serde_json::Value,
        typed: Option<&Value>,
        spec: &BlockSpec,
        within: &str,
    ) -> Result<serde_json::Value> {
        let null = serde_json::Value::Null;
        let mut out = serde_json::Map::new();
        for a in &spec.attrs {
            let raw = config.get(&a.name).unwrap_or(&null);
            let typed = typed_key(typed, &a.name);
            let fixup = self.fixup && !a.nested;
            let value = self.attribute(
                raw,
                typed.as_ref(),
                &a.ty,
                &a.implied,
                within,
                &a.name,
                fixup,
            )?;
            out.insert(a.name.clone(), value);
        }
        let empty = serde_json::json!({});
        for (name, nesting, inner) in &spec.blocks {
            let path = format!("{within}{name}");
            let given = config.get(name);
            let not_a_block = || match self.blocks {
                Some(_) => anyhow::anyhow!(
                    "Unsupported argument: An argument named \"{path}\" is not expected here. \
                     Did you mean to define a block of type \"{name}\"?"
                ),
                None => anyhow::anyhow!(
                    "Incorrect JSON value type: Either a JSON object or a JSON array is \
                     required, representing the contents of one or more \"{path}\" blocks."
                ),
            };
            if given.is_some() && self.blocks.is_some() && !self.written_as_block(&path) {
                return Err(not_a_block());
            }
            let missing_label = || {
                anyhow::anyhow!(
                    "Missing block label: At least one object property is required, whose name \
                     represents the {path} block's key."
                )
            };
            // hcl's JSON syntax looks for labels in a map block's value, null or a list too
            if *nesting == 4 && self.blocks.is_none() {
                match given {
                    Some(serde_json::Value::Null) => return Err(missing_label()),
                    Some(serde_json::Value::Array(vs)) if vs.is_empty() => {
                        return Err(missing_label())
                    }
                    _ => {}
                }
            }
            let raw = given.filter(|v| !v.is_null());
            let typed = typed_key(typed, name);
            let one = |v: &serde_json::Value, t: Option<Value>| match v {
                serde_json::Value::Object(_) => {
                    self.block(v, t.as_ref(), inner, &format!("{path}."))
                }
                // hcl's JSON syntax: a null in a list of bodies is a block with no content
                serde_json::Value::Null if self.blocks.is_none() => {
                    self.block(&empty, None, inner, &format!("{path}."))
                }
                v if super::unknown::is_unknown(v) => Ok(v.clone()),
                _ => Err(not_a_block()),
            };
            // .tf.json may give blocks as a list of bodies: none, one, or (an error) more; a
            // null is no block (hcl's JSON `unpackBlock`)
            let single = |v: &serde_json::Value, t: Option<Value>| match v {
                serde_json::Value::Null => Ok(None),
                serde_json::Value::Array(vs) if vs.len() > 1 => anyhow::bail!(
                    "Duplicate {path} block: Only one block of type \"{name}\" is allowed."
                ),
                serde_json::Value::Array(vs) => vs
                    .first()
                    .map(|v| one(v, typed_index(t.as_ref(), 0)))
                    .transpose(),
                v => one(v, t).map(Some),
            };
            let value = match (*nesting, raw) {
                (_, Some(v)) if super::unknown::is_unknown(v) => v.clone(),
                (1 | 5, raw) => {
                    match raw.map(|v| single(v, typed.clone())).transpose()?.flatten() {
                        Some(v) => v,
                        None if *nesting == 1 => null.clone(),
                        None => self.block(&empty, None, inner, &format!("{path}."))?,
                    }
                }
                (2 | 3, None) => serde_json::json!([]),
                (2 | 3, Some(serde_json::Value::Array(vs))) => serde_json::Value::Array(
                    (vs.iter().enumerate())
                        .map(|(i, v)| one(v, typed_index(typed.as_ref(), i)))
                        .collect::<Result<_>>()?,
                ),
                (2 | 3, Some(v)) => serde_json::Value::Array(vec![one(v, typed.clone())?]),
                (_, None) => empty.clone(),
                // Native syntax: oxid's parser refuses labelled nested blocks, so a map block
                // there has no label (hclsyntax's message)
                (_, Some(_)) if self.blocks.is_some() => anyhow::bail!(
                    "Missing key for {path}: All {name} blocks must have 1 labels (key)."
                ),
                (_, Some(serde_json::Value::Object(m))) if m.is_empty() => {
                    return Err(missing_label())
                }
                (_, Some(serde_json::Value::Object(m))) => serde_json::Value::Object(
                    m.iter()
                        .filter_map(|(k, v)| {
                            let t = typed_key(typed.as_ref(), k);
                            single(v, t).transpose().map(|v| Ok((k.clone(), v?)))
                        })
                        .collect::<Result<_>>()?,
                ),
                (_, Some(v)) => one(v, typed.clone())?,
            };
            out.insert(name.clone(), value);
        }
        Ok(serde_json::Value::Object(out))
    }

    /// One attribute `name` in the block at `within`, as hcldec's `AttrSpec` decodes it: the
    /// value (`typed`, else read from `raw`) converted to `ty`, written as JSON of its `implied`
    /// type. With `fixup`, blocks written for a list or set of objects are its elements
    /// (blocktoattr).
    #[allow(clippy::too_many_arguments)] // the attribute, its value both ways, and where it is
    fn attribute(
        &self,
        raw: &serde_json::Value,
        typed: Option<&Value>,
        ty: &crate::cty::Type,
        implied: &crate::cty::Type,
        within: &str,
        name: &str,
        fixup: bool,
    ) -> Result<serde_json::Value> {
        use crate::cty::Type;
        let path = format!("{within}{name}");
        let element = match ty {
            Type::List(e) | Type::Set(e) if fixup => match &**e {
                Type::Object(o) => Some(o),
                _ => None,
            },
            _ => None,
        };
        let filled;
        let raw = match element {
            _ if !self.written_as_block(&path) => raw,
            // Only `dynamic` blocks that made none: no blocks, so the attribute is unset (null),
            // as OpenTofu's blocktoattr leaves it, not an empty list (`route = []` would ask the
            // provider to remove every route).
            Some(_) if raw.as_array().is_some_and(|a| a.is_empty()) => &serde_json::Value::Null,
            Some(o) => {
                filled = self.blocks_as_elements(raw, o, &path)?;
                &filled
            }
            None => anyhow::bail!(
                "Unsupported block type: Blocks of type \"{path}\" are not expected here. Did \
                 you mean to define argument \"{name}\"? If so, use the equals sign to assign \
                 it a value."
            ),
        };
        let value = match typed.filter(|_| !self.written_as_block(&path)) {
            Some(v) => v.clone(),
            None => crate::cty::json::from_plain_json(raw, &Type::Dynamic)?,
        };
        let value = crate::cty::convert(&value, ty)
            .map_err(|e| anyhow::anyhow!("Inappropriate value for attribute \"{path}\": {e}."))?;
        Ok(crate::cty::json::to_oxid_json(&value, implied)?.0)
    }

    /// Blocks written for an attribute of a list or set of `element` objects, as the list of
    /// objects blocktoattr makes of them: each block's attributes decoded, unset ones null.
    fn blocks_as_elements(
        &self,
        raw: &serde_json::Value,
        element: &crate::cty::ObjectType,
        path: &str,
    ) -> Result<serde_json::Value> {
        let fixup = !element.attrs.values().any(type_skips_fixup);
        let within = format!("{path}.");
        let one = |v: &serde_json::Value| -> Result<serde_json::Value> {
            let Some(m) = v.as_object() else {
                return Ok(v.clone());
            };
            if let Some(k) = m.keys().find(|k| !element.attrs.contains_key(*k)) {
                let what = match self.written_as_block(&format!("{within}{k}")) {
                    true => "Unsupported block type: Blocks of type",
                    false => "Unsupported argument: An argument named",
                };
                anyhow::bail!("{what} \"{within}{k}\" is not expected here.");
            }
            let null = serde_json::Value::Null;
            element
                .attrs
                .iter()
                .map(|(k, t)| {
                    let raw = m.get(k).unwrap_or(&null);
                    Ok((
                        k.clone(),
                        self.attribute(raw, None, t, t, &within, k, fixup)?,
                    ))
                })
                .collect::<Result<_>>()
                .map(serde_json::Value::Object)
        };
        Ok(match raw {
            serde_json::Value::Array(vs) => {
                serde_json::Value::Array(vs.iter().map(one).collect::<Result<_>>()?)
            }
            v @ serde_json::Value::Object(_) => serde_json::Value::Array(vec![one(v)?]),
            v => v.clone(),
        })
    }
}

/// The part of a typed configuration at an object's attribute or a map's key `k`.
fn typed_key(v: Option<&Value>, k: &str) -> Option<Value> {
    match v?.unmarked() {
        Value::Object(m) | Value::Map(_, m) => m.get(k).cloned(),
        _ => None,
    }
}

/// The element `i` of a typed configuration's tuple or list.
fn typed_index(v: Option<&Value>, i: usize) -> Option<Value> {
    match v?.unmarked() {
        Value::Tuple(items) | Value::List(_, items) => items.get(i).cloned(),
        _ => None,
    }
}

/// The nodes `targets` name (by address or base address) and everything reachable from them in
/// `direction`: plan's `-target` set (dependencies) and destroy's (dependents), from one place.
fn targeted_nodes(
    graph: &petgraph::graph::DiGraph<DagNode, crate::dag::resource_graph::DependencyEdge>,
    targets: &[String],
    direction: petgraph::Direction,
) -> std::collections::HashSet<NodeIndex> {
    let mut included = std::collections::HashSet::new();
    for idx in graph.node_indices() {
        let node = &graph[idx];
        if matches!(node, DagNode::Output { .. }) {
            continue;
        }
        if targets.iter().any(|t| target_selects(t, node.address())) {
            collect_reachable(graph, idx, direction, &mut included);
        }
    }
    included
}

/// Whether the `-target` address `target` selects the instance `address`, as OpenTofu's
/// `TargetContains` (checked with `tofu plan -target`): a resource (`module.a[0].x.y`) selects
/// its instances in exactly that module instance, an instance (`x.y[0]`) only itself; a
/// module instance (`module.a[0]`) everything in it and in the modules it calls, and a
/// module target whose last step has no key (`module.a`, `module.a["k"].module.b`) every
/// instance of that call. Any other step without a key is the instance without a key, so
/// `module.a.x.y` does not select `module.a["k"].x.y`.
pub fn target_selects(target: &str, address: &str) -> bool {
    use crate::config::address::{Address, ModuleInstance};
    let Ok(a) = Address::parse(address) else {
        return target == address || address.split('[').next() == Some(target);
    };
    if let Ok(t) = Address::parse(target) {
        return t.mode == a.mode
            && t.type_ == a.type_
            && t.name == a.name
            && t.module == a.module
            && (t.key.is_none() || t.key == a.key);
    }
    let (Ok(t), m) = (ModuleInstance::parse(target), a.module_instance()) else {
        return false;
    };
    let last = t.0.len().saturating_sub(1);
    !t.is_root()
        && t.0.len() <= m.0.len()
        && (t.0.iter().zip(&m.0).enumerate())
            .all(|(i, ((tn, tk), (mn, mk)))| tn == mn && (tk == mk || (i == last && tk.is_none())))
}

/// Whether the address `a` (stored or configured) is a data source's.
pub fn is_data_address(a: &str) -> bool {
    match crate::config::address::Address::parse(a) {
        Ok(a) => a.mode == crate::config::address::Mode::Data,
        Err(_) => a.starts_with("data."),
    }
}

/// Fail if another run is changing one of the `read` resources (it holds a lock, or has an
/// operation journaled, there): its committed row may be the object being replaced. `reader`: the
/// change about to be made (the apply then stops), or `None` before anything is applied.
async fn refuse_changing_reads(
    backend: &dyn StateBackend,
    workspace_id: &str,
    read: &[String],
    reader: Option<&str>,
) -> Result<()> {
    if read.is_empty() {
        return Ok(());
    }
    let busy = backend
        .locked_by_others(workspace_id, read, crate::state::lock::process_holder())
        .await?;
    let Some(dep) = busy.first() else {
        return Ok(());
    };
    if let Some(reader) = reader {
        crate::state::lock::request_stop();
        anyhow::bail!(
            "{dep} (read by {reader}) is being changed by another run, so nothing more is \
             applied. Re-run apply once that run is done."
        );
    }
    // Nothing applied yet: a refusal, recorded as one (`lock_held`).
    Err(crate::state::error::Refused::error(
        "lock_held",
        format!(
            "{dep} (read by this apply) is being changed by another run. Re-run apply once \
             that run is done."
        ),
    ))
}

/// The managed resources whose values `idx` passes on: itself if it is one, else (a data
/// source) those it reads, transitively.
fn collect_read_resources(
    graph: &petgraph::graph::DiGraph<DagNode, crate::dag::resource_graph::DependencyEdge>,
    idx: NodeIndex,
    out: &mut std::collections::HashSet<NodeIndex>,
) {
    match graph[idx] {
        DagNode::Resource { .. } => {
            out.insert(idx);
        }
        DagNode::DataSource { .. } => {
            for (dep, _) in crate::dag::resource_graph::edges_in(graph, idx) {
                collect_read_resources(graph, dep, out);
            }
        }
        // Orders only: passes no value on.
        DagNode::Output { .. }
        | DagNode::Barrier { .. }
        | DagNode::Check { .. }
        | DagNode::Ephemeral { .. } => {}
    }
}

/// Collect a node and everything reachable from it in `direction` into a set. Edges go from
/// dependency → dependent: `Incoming` collects dependencies, `Outgoing` dependents.
fn collect_reachable(
    graph: &petgraph::graph::DiGraph<DagNode, crate::dag::resource_graph::DependencyEdge>,
    start: petgraph::graph::NodeIndex,
    direction: petgraph::Direction,
    included: &mut std::collections::HashSet<petgraph::graph::NodeIndex>,
) {
    if !included.insert(start) {
        return; // Already visited
    }
    for neighbor in graph.neighbors_directed(start, direction) {
        collect_reachable(graph, neighbor, direction, included);
    }
}

/// Record each changed resource's outcome in `run_resources` (best effort, like history).
async fn record_run_resources(
    backend: &dyn StateBackend,
    run_id: Option<&str>,
    results: &[NodeResult],
    actions: HashMap<&str, &str>,
) {
    let Some(run_id) = run_id else {
        return;
    };
    let mut rows = Vec::new();
    for r in results {
        let Some(action) = actions.get(r.address.as_str()) else {
            continue;
        };
        let (status, error_message) = match &r.status {
            NodeStatus::Succeeded => ("succeeded", None),
            NodeStatus::Failed(e) => ("failed", Some(e)),
            NodeStatus::Skipped(e) => ("skipped", Some(e)),
            NodeStatus::Pending | NodeStatus::Running => ("pending", None),
        };
        // Masked as `runs.error_message` is: a provider's text may hold a secret.
        let error_message = error_message.map(|e| super::eval::mask_run_secrets(e));
        rows.push(crate::state::models::ResourceResult {
            address: r.address.clone(),
            action: action.to_string(),
            status: status.to_string(),
            started_at: None,
            completed_at: None,
            error_message,
            diff_json: None,
        });
    }
    if let Err(e) = backend.record_resource_results(run_id, &rows).await {
        tracing::warn!(error = %format!("{e:#}"), "Failed to record run results");
    }
}

/// Executor that destroys the selected (`to_destroy`) resource nodes it is given, from their
/// stored (or refreshed) states. Used for `destroy` and for orphaned instances during apply.
#[allow(clippy::too_many_arguments)]
fn destroy_executor(
    pm: Arc<ProviderManager>,
    writer: StateWriter,
    ws_id: String,
    var_defaults: HashMap<String, Value>,
    scopes: Arc<NodeScopes>,
    resource_states: Arc<DashMap<String, Value>>,
    stored_states: Arc<HashMap<String, StoredInstance>>,
    to_destroy: Arc<std::collections::HashSet<String>>,
    // Implied moves (address -> stored row address): the row a delete removes
    moves: Arc<HashMap<String, String>>,
    // Destroy-time provisioners by address (see `destroy_provisioners`)
    prov: Arc<HashMap<String, DestroyProvisioners>>,
) -> NodeExecutor {
    Box::new(move |_idx: NodeIndex, node: DagNode| {
        let prov = Arc::clone(&prov);
        let pm = Arc::clone(&pm);
        let ws_id = ws_id.clone();
        let writer = writer.clone();
        let var_defaults = var_defaults.clone();
        let scopes = Arc::clone(&scopes);
        let resource_states = Arc::clone(&resource_states);
        let stored_states = Arc::clone(&stored_states);
        let to_destroy = Arc::clone(&to_destroy);
        let moves = Arc::clone(&moves);

        Box::pin(async move {
            let DagNode::Resource {
                ref address,
                ref resource_type,
                ref provider_source,
                ref config,
                ..
            } = node
            else {
                return Ok(None);
            };
            // Current state, as loaded under this run's locks
            let Some(stored) = stored_states
                .get(address)
                .filter(|_| to_destroy.contains(address))
            else {
                debug!(address = %address, "Not selected for destroy, skipping");
                return Ok(None);
            };
            let eval_ctx = scopes.context(&var_defaults, &resource_states, &node);

            let schema = pm
                .get_resource_schema(provider_source, resource_type)
                .await
                .ok()
                .flatten();
            let (upgraded, _) = upgrade_stored(
                &pm,
                provider_source,
                resource_type,
                stored,
                schema.as_deref(),
            )
            .await
            .with_context(|| format!("{}: upgrading state failed", address))?;
            // Pad current_state with all schema attributes (provider requires all keys)
            let current_state = Some(match schema {
                Some(ref schema) => build_full_resource_config(&upgraded, schema),
                None => upgraded,
            });

            // Values not in state (e.g. data sources) are sent as null for a delete
            let user_config = super::unknown::strip_unknowns(
                &attributes_to_json(&config.attributes, &eval_ctx)
                    .with_context(|| format!("{}: invalid configuration", address))?,
            );

            // The configuration decoded against the schema
            let config_json = decode_for(
                &pm,
                provider_source,
                resource_type,
                false,
                (&user_config, None),
                written_blocks(config),
            )
            .await
            .with_context(|| format!("{address}: invalid configuration"))?;

            if let Some(current) = &current_state {
                let scope = &eval_ctx.scope;
                run_destroy_provisioners(prov.get(address), address, current, stored, scope)
                    .await?;
            }

            // Plan destroy (proposed_new_state = null)
            let plan_result = pm
                .plan_resource(
                    provider_source,
                    resource_type,
                    current_state.as_ref(),
                    None, // null planned state = destroy
                    &config_json,
                    &stored.private,
                )
                .await?;

            // Apply destroy
            let apply = pm.apply_resource(
                provider_source,
                resource_type,
                current_state.as_ref(),
                None, // null planned state = destroy
                &config_json,
                &plan_result.planned_private,
            );
            let row = moves.get(address).unwrap_or(address);
            // shortcut: a failed delete keeps the stored row, not the refreshed object (Terraform
            // saves the refreshed one); upgrade if stale rows after failed destroys matter.
            writer
                .provider_apply(row, "delete", current_state.as_ref(), apply)
                .await?;

            // Remove from state (unless another run wrote it meanwhile), with its history
            writer
                .commit(row, RowWrite::Delete(stored.version), "delete", None, None)
                .await?;

            let resource_id = current_state
                .as_ref()
                .and_then(|s| s.get("id"))
                .and_then(|v| v.as_str())
                .unwrap_or("");

            info!(
                event = "resource.destroy.complete",
                address = %address,
                resource_type = %resource_type,
                resource_id = %resource_id,
                provider = %provider_source,
                action = "delete",
                workspace = %ws_id,
                "Resource destroyed"
            );

            // Return the prior state's ID so the walker can display it
            Ok((!resource_id.is_empty()).then(|| serde_json::json!({ "id": resource_id })))
        })
    })
}

/// Resource instances in state that the configuration no longer declares (`count` lowered,
/// a block removed): Terraform's orphans, planned for deletion. With `targets`, only the
/// targeted ones.
fn orphan_rows<'a>(
    graph: &resource_graph::ResourceGraph,
    rows: &'a [crate::state::models::ResourceState],
    targets: &[String],
) -> Vec<&'a crate::state::models::ResourceState> {
    let declared: std::collections::HashSet<&str> = graph
        .node_weights()
        .filter(|n| matches!(n, DagNode::Resource { .. }))
        .map(|n| n.address())
        .collect();
    rows.iter()
        .filter(|r| r.resource_mode != "data" && !is_data_address(&r.address))
        .filter(|r| !declared.contains(r.address.as_str()))
        .filter(|r| targets.is_empty() || targets.iter().any(|t| target_selects(t, &r.address)))
        .collect()
}

/// Whether `instance` is one of a provider `for_each` configuration (`hashicorp/aws.r["x"]`).
fn is_keyed_instance(instance: &str) -> bool {
    (crate::provider::manager::split_instance(instance).1).is_some_and(|a| a.contains('['))
}

/// A stored provider `for_each` instance as the configuration names it: on either default
/// registry (tofu writes `registry.opentofu.org/...`), the hostless source the configuration's
/// instances are started from, so an orphan finds its configured instance. Others unchanged.
fn configured_instance(instance: String) -> String {
    use crate::state::models::{DEFAULT_PROVIDER_HOST, OPENTOFU_PROVIDER_HOST};
    let hostless = [DEFAULT_PROVIDER_HOST, OPENTOFU_PROVIDER_HOST]
        .iter()
        .find_map(|h| instance.strip_prefix(h)?.strip_prefix('/'));
    match hostless {
        Some(short) if is_keyed_instance(&instance) => short.to_string(),
        _ => instance,
    }
}

/// `instance` as recorded, its provider on either default registry, as the configuration's
/// source for that provider names it (on either default registry, one provider is the same, as
/// `moved_provider` sees it): an orphan recorded under the other host is destroyed by the
/// configured, installed provider. Others unchanged.
fn twin_instance(instance: String, provider_map: &HashMap<String, String>) -> String {
    use crate::provider::manager::{instance_module, instance_source, split_instance};
    use crate::state::models::{provider_fqn, DEFAULT_PROVIDER_HOST, OPENTOFU_PROVIDER_HOST};
    let one =
        |s: &str| provider_fqn(s).map(|f| f.replace(OPENTOFU_PROVIDER_HOST, DEFAULT_PROVIDER_HOST));
    let (source, alias) = split_instance(&instance);
    let default_host = [DEFAULT_PROVIDER_HOST, OPENTOFU_PROVIDER_HOST]
        .iter()
        .any(|h| source.to_ascii_lowercase().starts_with(&format!("{h}/")));
    if !default_host || instance_module(&instance).is_some() || is_keyed_instance(&instance) {
        return instance;
    }
    // Its own source configured: that one, whatever twins are configured too.
    if provider_map.values().any(|c| c == source) {
        return instance;
    }
    let configured = (provider_map.values())
        .filter(|c| one(c).is_some() && one(c) == one(source))
        .min();
    match configured {
        Some(c) if c != source => instance_source(c, alias),
        _ => instance,
    }
}

/// The provider instance recorded for a stored resource: oxid's `hashicorp/aws[.alias]`, or
/// imported Terraform state's `provider["registry.terraform.io/hashicorp/aws"][.alias]`.
/// Rows without one use the provider their type prefix implies.
fn stored_provider_instance(
    row: &crate::state::models::ResourceState,
    provider_map: &HashMap<String, String>,
) -> String {
    let p = crate::state::models::provider_instance(&row.provider_source);
    if !p.is_empty() {
        return twin_instance(configured_instance(p), provider_map);
    }
    let prefix = row.resource_type.split('_').next().unwrap_or_default();
    provider_map
        .get(prefix)
        .cloned()
        .unwrap_or_else(|| format!("hashicorp/{prefix}"))
}

/// Terraform's implied moves (1.1+): an instance stored as `x[0]` of a resource now declared
/// without `count`/`for_each` is `x`, and one stored as `x` of a resource now using `count`
/// is `x[0]`, when nothing is stored at the new address. Nothing else: `x[0]` is not `x["0"]`
/// (OpenTofu deletes one and creates the other; [`warn_possible_moves`] names the move).
/// Moves `rows` to their new addresses (in memory) and returns the moves, new address ->
/// stored address.
fn implied_moves(
    graph: &resource_graph::ResourceGraph,
    rows: &mut [crate::state::models::ResourceState],
) -> HashMap<String, String> {
    use crate::config::types::ResourceIndex;
    let at: HashMap<String, usize> = rows
        .iter()
        .enumerate()
        .map(|(i, r)| (r.address.clone(), i))
        .collect();
    let mut moves = HashMap::new();
    for node in graph.node_weights() {
        let DagNode::Resource {
            address,
            base_address,
            index,
            ..
        } = node
        else {
            continue;
        };
        let (from, key) = match index {
            None => (format!("{base_address}[0]"), None),
            Some(ResourceIndex::Count(0)) => (base_address.clone(), Some("0".to_string())),
            _ => continue,
        };
        if at.contains_key(address) {
            continue;
        }
        if let Some(&i) = at.get(&from).filter(|&&i| rows[i].resource_mode != "data") {
            rows[i].address = address.clone();
            rows[i].index_key = key;
            moves.insert(address.clone(), from);
        }
    }
    moves
}

/// Moves stored `rows` to the addresses plan gives them (see [`implied_moves`]), as destroy
/// and its preview see them. Returns the moves, new address -> stored address.
pub fn implied_destroy_moves(
    workspace: &WorkspaceConfig,
    rows: &mut [crate::state::models::ResourceState],
) -> Result<HashMap<String, String>> {
    let graph = state_graph(workspace, rows, true)?.graph;
    Ok(implied_moves(&graph, rows))
}

/// The graph of `workspace` for the commands that read no data source (design 0002, 4.3): a
/// `count` or `for_each` waiting for one takes the instances the stored `rows` hold under its
/// address. `destroy`: a sensitive `for_each` is taken.
pub fn state_graph(
    workspace: &WorkspaceConfig,
    rows: &[crate::state::models::ResourceState],
    destroy: bool,
) -> Result<resource_graph::BuiltGraph> {
    let addresses: Vec<String> = rows.iter().map(|r| r.address.clone()).collect();
    resource_graph::build_graph(
        workspace,
        &build_provider_map(workspace),
        &build_variable_defaults(workspace)?,
        resource_graph::Expansion::State(&addresses),
        destroy,
    )
}

/// Refuses applying `plan` to a graph that expands other instances than it planned (a
/// `count` or `for_each` whose inputs changed since, in a way the other checks did not see):
/// every planned instance but those it deletes or forgets must be in the graph, and without
/// `-target` every resource instance of the graph must be planned.
fn refuse_other_instances(
    graph: &resource_graph::ResourceGraph,
    nodes: &HashMap<String, NodeIndex>,
    plan: &PlanSummary,
) -> Result<()> {
    let stale = |what: String| {
        Err(crate::state::error::Refused::error(
            "plan_stale",
            format!(
                "{what}: the configuration expands other instances than this plan was made with."
            ),
        ))
    };
    let gone =
        |c: &&PlannedChange| matches!(c.action, ResourceAction::Delete | ResourceAction::Forget);
    for c in plan.changes.iter().filter(|c| !gone(c)) {
        if !nodes.contains_key(&c.address) {
            return stale(format!("{} is no longer an instance", c.address));
        }
    }
    if !plan.targeted {
        let planned: HashSet<&str> = plan.changes.iter().map(|c| c.address.as_str()).collect();
        for n in graph.node_weights() {
            if matches!(n, DagNode::Resource { .. }) && !planned.contains(n.address()) {
                return stale(format!("{} was not planned", n.address()));
            }
        }
    }
    Ok(())
}

/// The graph `plan` was made from (design 0002, 4.3; design 0005): a `count` or `for_each`
/// that waited for resources expands from the data the plan read and the managed resources'
/// values it expanded from, so apply expands the instances plan expanded. `scope` types the
/// values.
pub fn plan_graph(
    workspace: &WorkspaceConfig,
    provider_map: &HashMap<String, String>,
    var_defaults: &HashMap<String, Value>,
    plan: &PlanSummary,
    scope: &EvalScope,
) -> Result<resource_graph::BuiltGraph> {
    let read = |c: &&PlannedChange| c.action == ResourceAction::Read;
    // Whole data sources only: one with an instance read at apply is not taken.
    let unread: HashSet<String> = (plan.changes.iter().filter(read))
        .filter(|c| c.planned_state.is_none())
        .map(|c| super::eval::type_key(&c.address).into_owned())
        .collect();
    let values: HashMap<String, Value> = (plan.changes.iter().filter(read))
        .filter(|c| !unread.contains(super::eval::type_key(&c.address).as_ref()))
        .chain(&plan.expansion_values)
        .filter_map(|c| {
            let state = c.planned_state.as_ref()?;
            let marks = &c.new_sensitive;
            Some((
                c.address.clone(),
                scope.state_value(&c.address, state, marks),
            ))
        })
        .collect();
    let built = resource_graph::build_graph_in(
        workspace,
        provider_map,
        var_defaults,
        resource_graph::Expansion::Data(&values),
        false,
        scope.fn_env.clone(),
    )?;
    if let Some(p) = built.pending.first() {
        return Err(pending_error(p));
    }
    Ok(built)
}

/// Graph of orphaned instances to destroy (see [`add_orphans`]).
fn orphan_graph(
    orphans: &[&crate::state::models::ResourceState],
    provider_map: &HashMap<String, String>,
) -> resource_graph::ResourceGraph {
    let mut graph = resource_graph::ResourceGraph::new();
    add_orphans(
        &mut graph,
        orphans,
        provider_map,
        &HashMap::new(),
        &HashMap::new(),
    );
    graph
}

/// Add orphaned instances to `graph` to be destroyed, as nodes with an empty configuration
/// and their stored provider. State keeps no dependencies, so their order is inferred from
/// the `id`s their stored attributes hold (`stored`: the configured resources' states):
/// - before another orphan whose id it holds (a subnet before its VPC);
/// - before the update, replacement or deletion of a configured resource whose id it holds
///   (`changed` action `~`, `-/+` or `-`): a removed subnet goes before its VPC is replaced;
/// - after a changed configured resource that holds its id (it may use it until updated),
///   unless that would make a cycle.
fn add_orphans(
    graph: &mut resource_graph::ResourceGraph,
    orphans: &[&crate::state::models::ResourceState],
    provider_map: &HashMap<String, String>,
    stored: &HashMap<String, StoredInstance>,
    changed: &HashMap<String, String>,
) {
    use crate::dag::resource_graph::DependencyEdge::Implicit;
    let id_of = |state: &serde_json::Value| {
        state
            .get("id")
            .and_then(|v| v.as_str())
            .filter(|id| !id.is_empty())
            .map(String::from)
    };
    let held_by = |state: &serde_json::Value| {
        let mut held = Vec::new();
        strings(state, &mut held);
        held.into_iter()
            .collect::<std::collections::HashSet<String>>()
    };
    let configured: Vec<NodeIndex> = graph.node_indices().collect();
    let mut nodes = Vec::new();
    for row in orphans {
        let config = crate::config::types::ResourceConfig {
            resource_type: row.resource_type.clone(),
            name: row.resource_name.clone(),
            provider_ref: None,
            count: None,
            for_each: None,
            depends_on: vec![],
            lifecycle: Default::default(),
            attributes: HashMap::new(),
            block_paths: Default::default(),
            provisioners: vec![],
            connection: None,
            source_location: None,
        };
        let state: serde_json::Value =
            serde_json::from_str(&row.attributes_json).unwrap_or_default();
        let idx = graph.add_node(DagNode::Resource {
            address: row.address.clone(),
            base_address: crate::config::address::Address::parse(&row.address)
                .map(|a| a.base())
                .unwrap_or_else(|_| {
                    row.address
                        .split('[')
                        .next()
                        .unwrap_or_default()
                        .to_string()
                }),
            module: row.module_path.clone(),
            resource_type: row.resource_type.clone(),
            name: row.resource_name.clone(),
            provider_source: stored_provider_instance(row, provider_map),
            config,
            index: None,
            unsupported: Vec::new(),
        });
        nodes.push((idx, id_of(&state), held_by(&state)));
    }
    let Some(&(first, _, _)) = nodes.first() else {
        return;
    };
    for (a, _, held) in &nodes {
        for (b, id, _) in &nodes {
            if a != b && id.as_ref().is_some_and(|id| held.contains(id)) {
                graph.add_edge(*a, *b, Implicit);
            }
        }
    }
    // The configuration is acyclic: a cycle here is among the orphans.
    if petgraph::algo::is_cyclic_directed(&*graph) {
        debug!("orphan ordering is cyclic; destroying orphans without an order");
        graph.retain_edges(|g, e| g.edge_endpoints(e).is_none_or(|(a, _)| a < first));
    }
    let mut after = Vec::new();
    for c in configured {
        let address = graph[c].address();
        let (Some(action), Some(s)) = (changed.get(address), stored.get(address)) else {
            continue;
        };
        let (id, held) = (id_of(&s.state), held_by(&s.state));
        for (o, o_id, o_held) in &nodes {
            if matches!(action.as_str(), "-/+" | "-" | "~")
                && id.as_ref().is_some_and(|id| o_held.contains(id))
            {
                graph.add_edge(*o, c, Implicit);
            }
            if o_id.as_ref().is_some_and(|id| held.contains(id)) {
                after.push((c, *o));
            }
        }
    }
    for (c, o) in after {
        if !petgraph::algo::has_path_connecting(&*graph, o, c, None) {
            graph.add_edge(c, o, Implicit);
        }
    }
}

/// Addresses of the managed resources (not data sources) among stored rows: what
/// [`destroy_addresses`] may remove.
pub fn managed_addresses(
    rows: &[crate::state::models::ResourceState],
) -> std::collections::HashSet<String> {
    rows.iter()
        .filter(|r| r.resource_mode != "data")
        .map(|r| r.address.clone())
        .collect()
}

/// The resource instances `destroy` removes, sorted: everything in state (`rows`), or with
/// `targets` the targeted instances plus everything that depends on them, transitively
/// (Terraform's `destroy -target`). Those the configuration no longer declares are included
/// (all of them, or the targeted ones); those it only forgets are not. With `excludes`, the
/// excluded and what they depend on stay (`-exclude`, OpenTofu 1.9+).
pub fn destroy_addresses(
    workspace: &WorkspaceConfig,
    targets: &[String],
    excludes: &[String],
    rows: &[crate::state::models::ResourceState],
) -> Result<Vec<String>> {
    let graph = state_graph(workspace, rows, true)?.graph;
    let forget = forgotten_rows(workspace, &graph, rows)?;
    let mut out = destroy_addresses_in(&graph, targets, excludes, &managed_addresses(rows));
    out.retain(|a| !forget.contains_key(a));
    Ok(out)
}

/// The instances the configuration has that depend on `targets` (`excludes` and what they
/// depend on left out), in state or not: what a targeted destroy locks besides what it
/// destroys, since an apply may be creating one of them from a target right now.
pub fn destroy_dependents(
    workspace: &WorkspaceConfig,
    targets: &[String],
    excludes: &[String],
    rows: &[crate::state::models::ResourceState],
) -> Result<Vec<String>> {
    let graph = state_graph(workspace, rows, true)?.graph;
    let configured: std::collections::HashSet<String> = (graph.node_weights())
        .filter_map(|n| match n {
            DagNode::Resource { address, .. } if !is_data_address(address) => Some(address.clone()),
            _ => None,
        })
        .collect();
    Ok(destroy_addresses_in(&graph, targets, excludes, &configured))
}

/// The stored objects a destroy only forgets (`removed` blocks without `destroy = true`,
/// `lifecycle { destroy = false }`) among `rows` (with `targets`, the targeted ones), sorted.
pub fn forgotten_addresses(
    workspace: &WorkspaceConfig,
    targets: &[String],
    excludes: &[String],
    rows: &[crate::state::models::ResourceState],
) -> Result<Vec<String>> {
    let graph = state_graph(workspace, rows, true)?.graph;
    let forget = forgotten_rows(workspace, &graph, rows)?;
    let selected = destroy_addresses_in(&graph, targets, excludes, &managed_addresses(rows));
    let mut out: Vec<String> = selected
        .into_iter()
        .filter(|a| forget.contains_key(a))
        .collect();
    out.sort();
    Ok(out)
}

// ─── Unsupported constructs and destroy-time provisioners ──────────────────

/// A deleted instance's `when = destroy` provisioners, with what their evaluation may read
/// (`self` comes from the stored object): the instance key and its module.
#[derive(Debug, Clone)]
pub struct DestroyProvisioners {
    pub provisioners: Vec<crate::config::types::ProvisionerConfig>,
    /// The resource block's `connection` (a `removed` block has none).
    pub connection: Option<crate::config::types::ConnectionConfig>,
    /// `count.index` or `each.key`; `None` without one.
    pub key: Option<ResourceIndex>,
    /// The module instance path (`""` at the root).
    pub module_path: String,
    /// The module's directory (`path.module`).
    pub module_dir: std::path::PathBuf,
    /// `path.root`.
    pub root_dir: String,
}

impl DestroyProvisioners {
    /// What the provisioners are evaluated in: `self` (the object deleted), `count.index` or
    /// `each.key`, and `path.*` of the module, as OpenTofu allows a destroy-time provisioner
    /// nothing else (validated at load).
    fn context(&self, this: Value) -> EvalContext {
        let mut config = super::eval::ConfigScope::default();
        config.path = self.module_path.clone();
        config.dir = self.module_dir.to_string_lossy().into_owned();
        let mut scope = EvalScope::default();
        scope.config = Arc::new(config);
        scope.module = self.module_path.clone();
        scope.root_dir = self.root_dir.clone();
        let env = super::functions::FnEnv::new(super::functions::Phase::Apply, chrono::Utc::now());
        EvalContext::plan_only(HashMap::new())
            .with_scope(Arc::new(scope))
            .with_fn_env(env)
            .with_index(self.key.as_ref())
            .with_self(this)
    }
}

/// The destroy-time provisioners of the instance at `address`, from its resource block in
/// its module, or else the `removed` block naming it (`None` when neither has any): what runs
/// before its object is deleted. A block removed with no `removed` block runs none, as in
/// OpenTofu.
pub fn destroy_provisioners(
    workspace: &WorkspaceConfig,
    address: &str,
) -> Option<DestroyProvisioners> {
    use crate::config::address::{Address, Key, Mode};
    use crate::config::types::ProvisionerWhen;
    let a = Address::parse(address)
        .ok()
        .filter(|a| a.mode == Mode::Managed)?;
    let dirs = module_dirs(workspace);
    let config_path = super::eval::config_path(&a.module_instance());
    let destroy_time = |all: &[crate::config::types::ProvisionerConfig]| -> Vec<_> {
        (all.iter())
            .filter(|p| p.when == ProvisionerWhen::Destroy)
            .cloned()
            .collect()
    };
    let block = module_config(workspace, &config_path).and_then(|ws| {
        (ws.resources.iter()).find(|r| r.resource_type == a.type_ && r.name == a.name)
    });
    let (provisioners, connection, dir) = match block {
        Some(r) => (
            destroy_time(&r.provisioners),
            r.connection.clone(),
            dirs.get(&config_path).cloned(),
        ),
        // A `removed` block's, in the module it is declared in.
        None => config_tree(workspace).into_iter().find_map(|(path, ws)| {
            let r = (ws.removed.iter()).find(|r| {
                !r.provisioners.is_empty()
                    && Endpoint::parse(&r.from)
                        .is_ok_and(|from| removed_matches(&path, &from, address))
            })?;
            Some((
                destroy_time(&r.provisioners),
                None,
                dirs.get(&path).cloned(),
            ))
        })?,
    };
    if provisioners.is_empty() {
        return None;
    }
    let key = a.key.map(|k| match k {
        Key::Int(i) => ResourceIndex::Count(i as usize),
        // `each.value` is not available to a destroy-time provisioner.
        Key::Str(k) => ResourceIndex::ForEach(k, Arc::new(Value::null(crate::cty::Type::Dynamic))),
    });
    Some(DestroyProvisioners {
        provisioners,
        connection,
        key,
        module_path: a.module.clone(),
        module_dir: dir.unwrap_or_default().into(),
        root_dir: workspace.root_dir.clone(),
    })
}

/// [`destroy_provisioners`] of each of `addresses` that has some, by address.
fn destroy_provisioners_of<'a>(
    workspace: &WorkspaceConfig,
    addresses: impl Iterator<Item = &'a str>,
) -> HashMap<String, DestroyProvisioners> {
    if !has_provisioners(workspace) {
        return HashMap::new();
    }
    (addresses)
        .filter_map(|a| Some((a.to_string(), destroy_provisioners(workspace, a)?)))
        .collect()
}

/// Whether any resource or `removed` block of the tree has a provisioner (most configurations:
/// none, and the per-address lookups are skipped).
fn has_provisioners(workspace: &WorkspaceConfig) -> bool {
    config_tree(workspace).iter().any(|(_, ws)| {
        ws.resources.iter().any(|r| !r.provisioners.is_empty())
            || ws.removed.iter().any(|r| !r.provisioners.is_empty())
    })
}

/// The directory (`path.module`) of each module of the tree, by its path without keys.
fn module_dirs(workspace: &WorkspaceConfig) -> HashMap<String, String> {
    let root = match workspace.root_dir.as_str() {
        "" => ".".to_string(),
        d => d.to_string(),
    };
    let mut out = HashMap::from([(String::new(), root)]);
    for (path, ws) in config_tree(workspace) {
        for m in &ws.modules {
            let child = match path.as_str() {
                "" => format!("module.{}", m.name),
                p => format!("{p}.module.{}", m.name),
            };
            out.insert(child, m.dir.to_string_lossy().into_owned());
        }
    }
    out
}

/// Run the destroy-time provisioners `prov` of the instance at `address` before its object
/// `object` (stored as `stored`) is deleted, `self` typed by `scope`. A tainted object runs
/// none, as in OpenTofu.
async fn run_destroy_provisioners(
    prov: Option<&DestroyProvisioners>,
    address: &str,
    object: &serde_json::Value,
    stored: &StoredInstance,
    scope: &EvalScope,
) -> Result<()> {
    let Some(prov) = prov.filter(|_| !stored.tainted) else {
        return Ok(());
    };
    let this = scope.state_value(address, object, &stored.sensitive_attrs);
    let all: Vec<&crate::config::types::ProvisionerConfig> = prov.provisioners.iter().collect();
    let connection = prov.connection.as_ref();
    super::provisioner::run_all(address, &all, connection, &prov.context(this)).await
}

/// One instance's constructs oxid cannot run, as the refusal lists them.
fn unsupported_line(
    address: &str,
    what: &str,
    location: Option<&crate::config::types::SourceLocation>,
) -> String {
    match location {
        Some(l) => format!("{address}: {what} ({}:{})", l.file, l.line),
        None => format!("{address}: {what}"),
    }
}

/// The refusal of `lines` (sorted, one per construct and instance), code `unsupported`.
fn unsupported_refusal(mut lines: Vec<String>, addresses: Vec<String>) -> Result<()> {
    if lines.is_empty() {
        return Ok(());
    }
    lines.sort();
    lines.dedup();
    let constructs: Vec<&str> = (lines.iter())
        .filter_map(|l| l.split(": ").nth(1))
        .map(|w| w.split(" (").next().unwrap_or(w))
        .collect();
    Err(crate::state::error::Refused::with_details(
        "unsupported",
        format!(
            "This plan would run what oxid does not support yet, so nothing was changed:\n  {}\n\
             oxid runs `remote-exec` and `file` provisioners over SSH only; connect them with \
             `type = \"ssh\"`, or apply with OpenTofu.",
            lines.join("\n  ")
        ),
        serde_json::json!({ "construct": constructs.first(), "addresses": addresses }),
    ))
}

/// The destroy-time constructs oxid cannot run of the instance at `address`.
fn unsupported_destroy_lines(workspace: &WorkspaceConfig, address: &str) -> Vec<String> {
    let Some(prov) = destroy_provisioners(workspace, address) else {
        return Vec::new();
    };
    (prov.provisioners.iter())
        .filter(|p| resource_graph::uses_winrm(p, prov.connection.as_ref()))
        .map(|p| {
            let what = format!("{} (when = destroy)", resource_graph::winrm_what(p));
            unsupported_line(address, &what, p.location.as_ref())
        })
        .collect()
}

/// Refuse a plan that would run what oxid cannot, before it is returned or saved (design
/// 0007, 3.3): a create or replace of an instance whose node holds a create-time construct,
/// and a delete or replace (orphans included) whose destroy-time provisioners connect with
/// WinRM. One error lists every instance.
pub fn refuse_unsupported(
    plan: &PlanSummary,
    graph: &resource_graph::ResourceGraph,
    workspace: &WorkspaceConfig,
) -> Result<()> {
    use crate::config::types::ProvisionerWhen;
    let nodes: HashMap<&str, &Vec<resource_graph::Unsupported>> = (graph.node_weights())
        .filter_map(|n| match n {
            DagNode::Resource {
                address,
                unsupported,
                ..
            } if !unsupported.is_empty() => Some((address.as_str(), unsupported)),
            _ => None,
        })
        .collect();
    let (mut lines, mut addresses) = (Vec::new(), Vec::new());
    if nodes.is_empty() && !has_provisioners(workspace) {
        return Ok(());
    }
    for c in &plan.changes {
        let creates = matches!(c.action, ResourceAction::Create | ResourceAction::Replace);
        // A create_before_destroy's old object and a tainted object run none (as OpenTofu).
        let deletes = matches!(c.action, ResourceAction::Delete | ResourceAction::Replace)
            && !c.forget_prior
            && !c.create_before_destroy
            && c.action_reason.as_deref() != Some("replace_because_tainted");
        let before = lines.len();
        if let Some(all) = nodes.get(c.address.as_str()).filter(|_| creates) {
            for u in all.iter().filter(|u| u.when == ProvisionerWhen::Create) {
                lines.push(unsupported_line(&c.address, &u.what, u.location.as_ref()));
            }
        }
        if deletes {
            lines.extend(unsupported_destroy_lines(workspace, &c.address));
        }
        if lines.len() > before {
            addresses.push(c.address.clone());
        }
    }
    addresses.sort();
    unsupported_refusal(lines, addresses)
}

/// As [`refuse_unsupported`], for the destroy command's selected addresses (it does not
/// plan): their destroy-time provisioners, from their blocks or `removed` blocks.
pub fn refuse_unsupported_destroy(
    workspace: &WorkspaceConfig,
    to_destroy: &[String],
) -> Result<()> {
    let mut lines = Vec::new();
    let mut addresses = Vec::new();
    if !has_provisioners(workspace) {
        return Ok(());
    }
    for a in to_destroy {
        let found = unsupported_destroy_lines(workspace, a);
        if !found.is_empty() {
            addresses.push(a.clone());
        }
        lines.extend(found);
    }
    addresses.sort();
    unsupported_refusal(lines, addresses)
}

/// An ephemeral value in a resource's or data source's configuration `configured`, refused
/// with OpenTofu's error unless it is in a write-only attribute of the schema `block` (a data
/// source has none: `None`); before it becomes JSON, where its marks are gone (design 0007,
/// 4.1). Returns the paths that held one, as saved marks (all write-only).
pub fn check_ephemeral(
    address: &str,
    configured: &Value,
    block: Option<&serde_json::Value>,
) -> Result<Vec<String>> {
    use crate::cty::{Marks, Path, Step};
    fn parts(v: &Value, at: &mut Path, out: &mut Vec<Path>) {
        if v.marks().contains(Marks::EPHEMERAL) {
            // A null holds nothing to keep (`ephemeralasnull` makes one).
            if !v.unmarked().is_null() {
                out.push(at.clone());
            }
            return;
        }
        let mut each = |step: Step, x: &Value, out: &mut Vec<Path>| {
            at.0.push(step);
            parts(x, at, out);
            at.0.pop();
        };
        match v.unmarked() {
            Value::List(_, items) | Value::Set(_, items) | Value::Tuple(items) => {
                for (i, x) in items.iter().enumerate() {
                    each(Step::Index(i as u64), x, out);
                }
            }
            Value::Map(_, m) => m
                .iter()
                .for_each(|(k, x)| each(Step::Key(k.clone()), x, out)),
            Value::Object(m) => m
                .iter()
                .for_each(|(k, x)| each(Step::Attr(k.clone()), x, out)),
            _ => {}
        }
    }
    // Whether `path` is inside a write-only attribute of `block` (indexes and map keys of
    // nested collections skipped).
    fn write_only(block: &serde_json::Value, path: &[Step]) -> bool {
        let Some((Step::Attr(name), rest)) = path.split_first() else {
            return false;
        };
        let rest = match rest.first() {
            Some(Step::Index(_) | Step::Key(_)) => &rest[1..],
            _ => rest,
        };
        let named = |key: &str, list: &str| {
            (block
                .get(list)
                .and_then(|l| l.as_array())
                .into_iter()
                .flatten())
            .find(|x| x.get(key).and_then(|n| n.as_str()) == Some(name))
        };
        if let Some(a) = named("name", "attributes") {
            if a.get("write_only").and_then(|w| w.as_bool()) == Some(true) {
                return true;
            }
            return (a.get("nested_type").filter(|n| !n.is_null()))
                .is_some_and(|n| write_only(n, rest));
        }
        (named("type_name", "block_types").and_then(|b| b.get("block")))
            .is_some_and(|b| write_only(b, rest))
    }
    if super::test_fault("skip-ephemeral-check", address) {
        return Ok(Vec::new());
    }
    let mut found = Vec::new();
    parts(configured, &mut Path::default(), &mut found);
    let mut out = Vec::new();
    for path in found {
        if !block.is_some_and(|b| write_only(b, &path.0)) {
            let shown: String = (path.0.iter())
                .map(|s| match s {
                    Step::Attr(n) => format!(".{n}"),
                    Step::Key(k) => format!("[{}]", serde_json::Value::from(k.as_str())),
                    Step::Index(i) => format!("[{i}]"),
                })
                .collect();
            anyhow::bail!(
                "{address}: Ephemeral value used in non-ephemeral context: Attribute \"{shown}\" \
                 is referencing an ephemeral value but ephemeral values can be referenced only by \
                 other ephemeral attributes or by write-only ones."
            );
        }
        out.extend(path.to_mark_text());
    }
    Ok(out)
}

/// The saved marks of `configured`'s sensitive parts (an ephemeral value is not stored, so its
/// mark is not saved).
fn sensitive_marks(configured: &Value) -> Vec<String> {
    (configured.marked_paths().iter())
        .filter(|(_, m)| m.contains(crate::cty::Marks::SENSITIVE))
        .filter_map(|(p, _)| p.to_mark_text())
        .collect()
}

/// The error of an expansion `p` still unknown.
fn pending_error(p: &resource_graph::PendingExpansion) -> anyhow::Error {
    anyhow::anyhow!("{}", p.error)
}

/// Debug builds: the fault `ephemeral-answer:<address>` makes the provider's new object hold
/// one of the run's ephemeral values (in its `id`), as a provider bug would: the state writer
/// must refuse to store it.
fn ephemeral_answer_fault(address: &str, new_state: &mut Option<serde_json::Value>) {
    if !super::test_fault("ephemeral-answer", address) {
        return;
    }
    let value = super::journal::scanned().into_iter().next();
    if let (Some(obj), Some(v)) = (new_state.as_mut().and_then(|s| s.as_object_mut()), value) {
        obj.insert("id".into(), serde_json::Value::String(v));
    }
}

/// [`destroy_addresses`] in the destroy graph `graph`.
fn destroy_addresses_in(
    graph: &resource_graph::ResourceGraph,
    targets: &[String],
    excludes: &[String],
    in_state: &std::collections::HashSet<String>,
) -> Vec<String> {
    // `-exclude`: the excluded and what they depend on stay.
    let kept = targeted_nodes(graph, excludes, petgraph::Direction::Incoming);
    let reached: std::collections::HashSet<NodeIndex> = match targets.is_empty() {
        true => graph.node_indices().collect(),
        false => targeted_nodes(graph, targets, petgraph::Direction::Outgoing),
    };
    let reached: std::collections::HashSet<NodeIndex> =
        reached.into_iter().filter(|i| !kept.contains(i)).collect();
    let mut addresses: Vec<String> = reached
        .into_iter()
        .filter_map(|idx| match &graph[idx] {
            DagNode::Resource { address, .. } if in_state.contains(address) => {
                Some(address.clone())
            }
            _ => None,
        })
        .collect();
    // Instances in state that the configuration no longer declares (see `orphan_rows`)
    let declared: std::collections::HashSet<&str> = graph
        .node_weights()
        .filter(|n| matches!(n, DagNode::Resource { .. }))
        .map(|n| n.address())
        .collect();
    addresses.extend(
        in_state
            .iter()
            .filter(|a| !is_data_address(a) && !declared.contains(a.as_str()))
            .filter(|a| targets.is_empty() || targets.iter().any(|t| target_selects(t, a)))
            .filter(|a| !excludes.iter().any(|e| target_selects(e, a)))
            .cloned(),
    );
    addresses.sort();
    addresses
}

/// Convert a ResourceIndex to a JSON value for the plan output.
fn resource_index_to_json(
    index: Option<&crate::config::types::ResourceIndex>,
) -> Option<serde_json::Value> {
    match index {
        Some(crate::config::types::ResourceIndex::Count(i)) => {
            Some(serde_json::Value::Number((*i).into()))
        }
        Some(crate::config::types::ResourceIndex::ForEach(k, _)) => {
            Some(serde_json::Value::String(k.clone()))
        }
        None => None,
    }
}

/// The proposed new state sent to PlanResourceChange: Terraform's ProposedNew
/// (computed attributes left null in config keep their prior value), then `ignore_changes`.
pub fn proposed_state(
    schema: Option<&serde_json::Value>,
    prior: &serde_json::Value,
    config: &serde_json::Value,
    ignore: &[String],
) -> serde_json::Value {
    let proposed = match schema.and_then(|s| s.get("block")) {
        Some(block) => super::objchange::proposed_new(block, prior, config),
        None => config.clone(),
    };
    apply_ignore_changes(&proposed, prior, ignore)
}

/// Replace ignored attributes in the proposed config with prior state values
/// (`lifecycle.ignore_changes`, Terraform semantics; `all` ignores every attribute). A path
/// (`scaling_config[0].desired_size`, `tags["k"]`) replaces that part only, where both have it.
pub fn apply_ignore_changes(
    config: &serde_json::Value,
    prior: &serde_json::Value,
    ignore: &[String],
) -> serde_json::Value {
    let (Some(cfg), Some(prior_obj)) = (config.as_object(), prior.as_object()) else {
        return config.clone();
    };
    let mut out = cfg.clone();
    for (key, value) in out.iter_mut() {
        if ignore.iter().any(|i| i == "all" || i == key) {
            if let Some(p) = prior_obj.get(key) {
                *value = p.clone();
            }
        }
    }
    let mut out = serde_json::Value::Object(out);
    for path in ignore.iter().filter(|i| i.contains(['.', '['])) {
        let steps = ignore_path_steps(path);
        // A path into a dynamic value (written with its type), at any depth: replaced as a
        // typed value, so the value's type follows the part it takes from the prior one.
        if let Some(d) = dynamic_prefix(&out, &steps) {
            let part = json_at(prior, &steps[..d]).cloned();
            if let (Some(slot), Some(p)) = (json_at_mut(&mut out, &steps[..d]), part) {
                if let Some(kept) = ignore_in_dynamic(slot, &p, &steps[d..]) {
                    *slot = kept;
                }
            }
            continue;
        }
        if let Some(p) = json_at(prior, &steps).cloned() {
            if let Some(slot) = json_at_mut(&mut out, &steps) {
                *slot = p;
            }
        }
    }
    out
}

/// The length of the shortest prefix of `steps` at which `v` holds a dynamic value (written
/// with its type).
fn dynamic_prefix(v: &serde_json::Value, steps: &[String]) -> Option<usize> {
    (1..=steps.len()).find(|&k| json_at(v, &steps[..k]).is_some_and(crate::cty::json::is_wrapped))
}

/// The part of `state` at `path`, a part inside a dynamic value written with its own type, so
/// that comparing two of them compares types too (cty's `Equals`).
fn typed_part(state: &serde_json::Value, path: &[String]) -> Option<serde_json::Value> {
    use crate::cty::Type;
    let Some(d) = dynamic_prefix(state, path) else {
        return json_at(state, path).cloned();
    };
    let value = crate::cty::json::from_oxid_json(json_at(state, &path[..d])?, &Type::Dynamic);
    let part = value_at(&value.ok()?, &path[d..])?;
    Some(
        crate::cty::json::to_oxid_json(&part, &Type::Dynamic)
            .ok()?
            .0,
    )
}

/// `config`, a dynamic value written with its type, with the part at `steps` taken from
/// `prior`'s, written again with the type that gives; `None` when either lacks the part, or
/// when OpenTofu's `processIgnoreChangesIndividual` ignores nothing: a string index
/// (`["k"]`) into what is not a map ignores the whole value it indexes when it is the last
/// step, and nothing when it is not.
fn ignore_in_dynamic(
    config: &serde_json::Value,
    prior: &serde_json::Value,
    steps: &[String],
) -> Option<serde_json::Value> {
    use crate::cty::Type;
    let read = |v| crate::cty::json::from_oxid_json(v, &Type::Dynamic).ok();
    let (config, prior) = (read(config)?, read(prior)?);
    let mut steps = steps.to_vec();
    for i in 0..steps.len() {
        let parent = value_at(&config, &steps[..i])?;
        if !steps[i].starts_with("[\"") || matches!(parent.ty(), Type::Map(_)) {
            continue;
        }
        if i + 1 < steps.len() {
            return None;
        }
        steps.truncate(i);
        break;
    }
    let steps = &steps[..];
    let part = value_at(&prior, steps)?;
    value_at(&config, steps)?;
    let kept = replace_at(&config, steps, part)?;
    Some(
        crate::cty::json::to_oxid_json(&kept, &Type::Dynamic)
            .ok()?
            .0,
    )
}

/// An index step (`[0]`, `["k"]`) as a number or key, or an attribute name.
fn path_key(step: &str) -> Result<usize, String> {
    match step.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
        Some(i) => i
            .parse::<usize>()
            .map_err(|_| serde_json::from_str::<String>(i).unwrap_or_default()),
        None => Err(step.to_string()),
    }
}

/// The part of `v` at `steps` (an object's attribute or a map's key, a list's or tuple's
/// element).
fn value_at(v: &Value, steps: &[String]) -> Option<Value> {
    let Some((step, rest)) = steps.split_first() else {
        return Some(v.clone());
    };
    let child = match (v.unmarked(), path_key(step)) {
        (Value::Object(m) | Value::Map(_, m), Err(k)) => m.get(&k)?.clone(),
        (Value::List(_, items) | Value::Tuple(items), Ok(i)) => items.get(i)?.clone(),
        _ => return None,
    };
    value_at(&child, rest)
}

/// `v` with the part at `steps` replaced by `part`; a list or map whose elements no longer
/// share a type becomes a tuple or object, as cty would unify them.
fn replace_at(v: &Value, steps: &[String], part: Value) -> Option<Value> {
    let Some((step, rest)) = steps.split_first() else {
        return Some(part);
    };
    Some(match (v.unmarked(), path_key(step)) {
        (Value::Object(m), Err(k)) => {
            let mut m = (**m).clone();
            let new = replace_at(m.get(&k)?, rest, part)?;
            m.insert(k, new);
            Value::object(m)
        }
        (Value::Map(e, m), Err(k)) => {
            let mut m = (**m).clone();
            let new = replace_at(m.get(&k)?, rest, part)?;
            m.insert(k, new);
            Value::map((*e).clone(), m.clone()).unwrap_or_else(|_| Value::object(m))
        }
        (Value::List(e, items), Ok(i)) => {
            let mut items = items.to_vec();
            let new = replace_at(items.get(i)?, rest, part)?;
            items[i] = new;
            Value::list((*e).clone(), items.clone()).unwrap_or_else(|_| Value::tuple(items))
        }
        (Value::Tuple(items), Ok(i)) => {
            let mut items = items.to_vec();
            let new = replace_at(items.get(i)?, rest, part)?;
            items[i] = new;
            Value::tuple(items)
        }
        _ => return None,
    })
}

/// The configuration sent to the provider when the object exists: the parts
/// `ignore_changes` names are the prior object's, as OpenTofu's `processIgnoreChanges` sends
/// them (a replacement keeps them too). `all` changes only the proposed value.
fn ignored_config(
    config: &serde_json::Value,
    prior: &serde_json::Value,
    ignore: &[String],
) -> serde_json::Value {
    let named: Vec<String> = ignore.iter().filter(|i| *i != "all").cloned().collect();
    apply_ignore_changes(config, prior, &named)
}

/// An `ignore_changes` path (`a[0].b`, `a["k"]`) as reference steps (`a`, `[0]`, `b`, `["k"]`).
fn ignore_path_steps(path: &str) -> Vec<String> {
    let mut steps = Vec::new();
    let mut rest = path;
    while !rest.is_empty() {
        if let Some(r) = rest.strip_prefix('[') {
            let end = match r.strip_prefix('"') {
                // A quoted key: up to its closing quote (keys hold no escapes, as T2 checks).
                Some(q) => q.find('"').map(|e| e + 2).unwrap_or(r.len()),
                None => r.find(']').unwrap_or(r.len()),
            };
            steps.push(format!("[{}]", &r[..end.min(r.len())]));
            rest = r.get(end + 1..).unwrap_or_default();
        } else {
            let r = rest.strip_prefix('.').unwrap_or(rest);
            let end = r.find(['.', '[']).unwrap_or(r.len());
            steps.push(r[..end].to_string());
            rest = &r[end..];
        }
    }
    steps
}

/// [`json_at`], mutable.
fn json_at_mut<'v>(
    v: &'v mut serde_json::Value,
    path: &[String],
) -> Option<&'v mut serde_json::Value> {
    let mut at = v;
    for step in path {
        at = match step.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            Some(i) => match i.parse::<usize>() {
                Ok(n) => at.get_mut(n)?,
                Err(_) => at.get_mut(serde_json::from_str::<String>(i).ok()?)?,
            },
            None => at.get_mut(step.as_str())?,
        };
    }
    Some(at)
}

/// Refuse `lifecycle.ignore_changes` entries naming an attribute the resource schema does
/// not have (Terraform: "Unsupported attribute"); only their first segment is checked.
fn check_ignore_changes(
    address: &str,
    ignore: &[String],
    schema: &serde_json::Value,
) -> Result<()> {
    let block = schema.get("block");
    let names = |key: &str, field: &str| -> Vec<&str> {
        block
            .and_then(|b| b.get(key))
            .and_then(|a| a.as_array())
            .into_iter()
            .flatten()
            .filter_map(|i| i.get(field)?.as_str())
            .collect()
    };
    let mut known = names("attributes", "name");
    known.extend(names("block_types", "type_name"));
    for entry in ignore.iter().filter(|e| *e != "all") {
        let root = entry.split(['.', '[']).next().unwrap_or(entry);
        if !known.contains(&root) {
            anyhow::bail!(
                "{address}: lifecycle.ignore_changes refers to `{entry}`, but the resource has no attribute `{root}`"
            );
        }
    }
    Ok(())
}

/// Refuse to delete or replace a resource that sets `lifecycle.prevent_destroy`.
pub fn check_prevent_destroy(
    address: &str,
    action: &ResourceAction,
    lifecycle: &crate::config::types::LifecycleConfig,
) -> Result<()> {
    let verb = match action {
        ResourceAction::Delete => "destroyed",
        ResourceAction::Replace => "replaced",
        _ => return Ok(()),
    };
    // `destroy = false` forgets instead: `prevent_destroy` has no effect, as in OpenTofu.
    if lifecycle.prevent_destroy && !lifecycle.skip_destroy {
        anyhow::bail!(
            "{address}: Instance cannot be destroyed: Resource {address} has \
             lifecycle.prevent_destroy set, but the plan calls for this resource to be {verb}. \
             To avoid this error, either disable lifecycle.prevent_destroy or change the \
             configuration so it is not {verb}."
        );
    }
    Ok(())
}

/// Refuse a destroy that would delete a configured instance in `to_destroy` whose block sets
/// `prevent_destroy`, before anything is planned or deleted: `destroy` and its preview
/// (`plan --destroy`) refuse alike.
fn check_destroy_prevent_destroy(
    graph: &resource_graph::ResourceGraph,
    to_destroy: &HashSet<String>,
) -> Result<()> {
    for node in graph.node_weights() {
        if let DagNode::Resource {
            address, config, ..
        } = node
        {
            if to_destroy.contains(address) {
                check_prevent_destroy(address, &ResourceAction::Delete, &config.lifecycle)?;
            }
        }
    }
    Ok(())
}

/// Refuse to delete an orphaned instance (removed by lowering `count` or shrinking
/// `for_each`) whose resource block is still configured with `prevent_destroy`, as Terraform
/// does. Only removing the whole block lifts the protection.
fn check_orphans_prevent_destroy(
    workspace: &WorkspaceConfig,
    orphans: &[&crate::state::models::ResourceState],
) -> Result<()> {
    for row in orphans {
        let Ok(a) = crate::config::address::Address::parse(&row.address) else {
            continue;
        };
        let path = super::eval::config_path(&a.module_instance());
        let Some(ws) = module_config(workspace, &path) else {
            continue;
        };
        if let Some(r) =
            (ws.resources.iter()).find(|r| r.resource_type == a.type_ && r.name == a.name)
        {
            check_prevent_destroy(&row.address, &ResourceAction::Delete, &r.lifecycle)?;
        }
    }
    Ok(())
}

/// Fail if a value sent to or received from a provider during apply is still unknown.
fn ensure_known(address: &str, what: &str, value: &serde_json::Value) -> Result<()> {
    if contains_unknown(value) {
        anyhow::bail!(
            "{}: {} contains values that are still unknown during apply: {}",
            address,
            what,
            unknown_paths(value).join(", ")
        );
    }
    Ok(())
}

/// Create a new object (plan null -> config, then apply, journaled as `replace-create`), from
/// `checked`, the create plan already checked against the approved plan, when there is one.
async fn create_instance(
    pm: &ProviderManager,
    writer: &StateWriter,
    address: &str,
    provider_source: &str,
    resource_type: &str,
    config_json: &serde_json::Value,
    checked: Option<crate::provider::protocol::PlanResult>,
) -> Result<crate::provider::protocol::ApplyResult> {
    let create_plan = match checked {
        Some(plan) => plan,
        None => {
            pm.plan_resource(
                provider_source,
                resource_type,
                None,
                Some(config_json),
                config_json,
                &[],
            )
            .await?
        }
    };
    let apply = pm.apply_resource(
        provider_source,
        resource_type,
        None,
        create_plan.planned_state.as_ref(),
        config_json,
        &create_plan.planned_private,
    );
    writer
        .provider_apply(
            address,
            "replace-create",
            create_plan.planned_state.as_ref(),
            apply,
        )
        .await
}

/// Destroy an existing object (plan prior -> null, then apply, journaled as `delete`).
#[allow(clippy::too_many_arguments)]
async fn destroy_instance(
    pm: &ProviderManager,
    writer: &StateWriter,
    address: &str,
    // Journaled as: `delete`, or `replace-destroy` for a create_before_destroy's old object
    action: &str,
    provider_source: &str,
    resource_type: &str,
    prior: &serde_json::Value,
    prior_private: &[u8],
    config_json: &serde_json::Value,
) -> Result<()> {
    let destroy_plan = pm
        .plan_resource(
            provider_source,
            resource_type,
            Some(prior),
            None,
            config_json,
            prior_private,
        )
        .await?;
    let apply = pm.apply_resource(
        provider_source,
        resource_type,
        Some(prior),
        None,
        config_json,
        &destroy_plan.planned_private,
    );
    writer
        .provider_apply(address, action, Some(prior), apply)
        .await?;
    Ok(())
}

/// Save the prior states this plan upgraded to (or first recorded) the provider's current
/// schema version, or refreshed to other values, for resources it leaves unchanged (apply
/// writes the changed ones), so later runs need no upgrade and see no drift, the schema
/// marks they lack (`missing_marks`) and a changed `lifecycle { destroy }`. Each write is
/// checked against the row version the plan was made from (`planned_versions`); a resource
/// written since is left as it is.
pub async fn save_upgraded_states(
    backend: &dyn StateBackend,
    workspace_id: &str,
    plan: &PlanSummary,
    planned_versions: &HashMap<String, i64>,
    // The run saving them, whose revision a changed `lifecycle { destroy }` takes
    run_id: Option<&str>,
) -> Result<()> {
    for change in plan
        .changes
        .iter()
        .filter(|c| c.action == ResourceAction::NoOp)
    {
        let upgraded = change
            .upgraded_schema_version
            .zip(change.prior_state.as_ref());
        let Some(&expected) = planned_versions.get(&change.address) else {
            continue;
        };
        if upgraded.is_none()
            && change.missing_marks.is_empty()
            && change.resave_marks.is_empty()
            && change.save_skip_destroy.is_none()
            && change.save_provider.is_none()
        {
            continue;
        }
        // Locked for the write, so a run that locks it next sees the new version and refuses
        // its plan as stale; one that holds it (or the workspace) keeps it.
        // shortcut: a run that reads it (not locking it) and checks it during this write's few
        // milliseconds stops as if it were being changed; a fenced write without a lock row
        // would avoid that if it shows up.
        let lock = match backend
            .acquire_locks(
                workspace_id,
                std::slice::from_ref(&change.address),
                crate::state::lock::process_holder(),
                crate::state::lock::run_lock_ttl_secs(),
            )
            .await
        {
            Ok(lock) => lock,
            Err(e)
                if matches!(
                    e.downcast_ref::<crate::state::error::StateError>(),
                    Some(crate::state::error::StateError::LockHeld { .. })
                ) =>
            {
                continue;
            }
            // Best effort (SQLite busy with another run, say): the next apply saves it.
            Err(e) => {
                debug!(address = %change.address, error = %format!("{e:#}"), "Not saving the refreshed or upgraded state");
                continue;
            }
        };
        let ids: Vec<String> = lock.iter().map(|l| l.lock_id.clone()).collect();
        let saved = save_unchanged_row(backend, workspace_id, change, expected, run_id).await;
        backend.release_locks(&ids).await?;
        saved?;
    }
    // A row an update wrote keeps its stored provider (the row writes leave it): the instance
    // the plan used is recorded now. Only a row this apply wrote (its version moved); a
    // replacement's new row has it already.
    for change in plan
        .changes
        .iter()
        .filter(|c| c.action != ResourceAction::NoOp)
    {
        let Some(to) = change.save_provider.as_deref() else {
            continue;
        };
        let Some(row) = backend.get_resource(workspace_id, &change.address).await? else {
            continue;
        };
        if row.provider_source != to && Some(row.version) != change.prior_version {
            (backend.record_resource_provider(
                workspace_id,
                &change.address,
                &row.provider_source,
                to,
                crate::state::lock::process_holder(),
            ))
            .await?;
        }
    }
    Ok(())
}

/// Write `change`'s upgraded or refreshed prior state and its marks over the stored row, if
/// the row is still at version `expected` (see [`save_upgraded_states`]).
async fn save_unchanged_row(
    backend: &dyn StateBackend,
    workspace_id: &str,
    change: &PlannedChange,
    expected: i64,
    run_id: Option<&str>,
) -> Result<()> {
    let upgraded = change
        .upgraded_schema_version
        .zip(change.prior_state.as_ref());
    let Some(mut row) = backend.get_resource(workspace_id, &change.address).await? else {
        return Ok(());
    };
    if let Some((schema_version, state)) = upgraded {
        let refreshed = serde_json::to_string(state)?;
        // Saved whatever its bytes, as any object a provider returns (see `commit_row`).
        row.attributes_json = refreshed;
        row.private = change.prior_private.clone();
        row.schema_version = Some(schema_version);
    }
    if !change.resave_marks.is_empty() {
        row.sensitive_attrs = change.resave_marks.clone();
    }
    if let Some(skip) = change.save_skip_destroy {
        // From this configuration, as the apply path stamps it (design 0008, 21.3).
        if row.skip_destroy != skip {
            row.revision = crate::revision::stamp(&change.address, run_id);
        }
        row.skip_destroy = skip;
    }
    row.sensitive_attrs
        .extend(change.missing_marks.iter().cloned());
    row.sensitive_attrs.sort();
    row.sensitive_attrs.dedup();
    row.updated_at = chrono::Utc::now().to_rfc3339();
    let stored_provider = row.provider_source.clone();
    match (backend.upsert_resource_checked(
        &row,
        Some(expected),
        crate::state::lock::process_holder(),
    ))
    .await
    {
        Ok(_) => {
            info!(address = %change.address, "Saved upgraded state or marks");
            if let Some(to) = change.save_provider.as_deref() {
                (backend.record_resource_provider(
                    workspace_id,
                    &change.address,
                    &stored_provider,
                    to,
                    crate::state::lock::process_holder(),
                ))
                .await?;
            }
        }
        Err(e)
            if matches!(
                e.downcast_ref::<crate::state::error::StateError>(),
                Some(crate::state::error::StateError::StaleResource { .. })
            ) =>
        {
            debug!(address = %change.address, "State changed since the plan, not saving upgrade");
        }
        Err(e) => return Err(e),
    }
    Ok(())
}

/// Objects refreshed before a destroy ([`ResourceEngine::refresh_for_destroy`]), by address:
/// the stored instance with the current object and private data, its row version kept. A
/// null `state` means the object no longer exists: its row is removed, nothing is deleted.
pub type Refreshed = HashMap<String, StoredInstance>;

/// A stored resource instance: attributes plus what the provider protocol carries with them.
#[derive(Debug, Clone)]
pub struct StoredInstance {
    pub state: serde_json::Value,
    pub private: Vec<u8>,
    /// `None`: written before oxid recorded it, taken as the provider's current version.
    pub schema_version: Option<i32>,
    /// Row version (optimistic concurrency).
    pub version: i64,
    /// Hash of the stored object (attributes and private data), to tell two objects apart.
    pub fingerprint: u64,
    /// Top-level attributes masked when the object was saved.
    pub sensitive_attrs: Vec<String>,
    /// Saved from a create that failed part way: replaced by the next apply.
    pub tainted: bool,
    /// `lifecycle { destroy = false }` when last applied.
    pub skip_destroy: bool,
}

impl StoredInstance {
    pub fn from_row(row: &crate::state::models::ResourceState) -> Result<Self> {
        // SHA-256, not DefaultHasher: saved plans carry it, and builds must agree on it.
        use sha2::Digest;
        let mut h = sha2::Sha256::new();
        h.update((row.attributes_json.len() as u64).to_le_bytes());
        h.update(&row.attributes_json);
        h.update(&row.private);
        let fingerprint = u64::from_le_bytes(h.finalize()[..8].try_into().expect("8 bytes"));
        Ok(Self {
            state: serde_json::from_str(&row.attributes_json)
                .with_context(|| format!("{}: corrupt state", row.address))?,
            private: row.private.clone(),
            schema_version: row.schema_version,
            version: row.version,
            fingerprint,
            sensitive_attrs: row.sensitive_attrs.clone(),
            tainted: row.status == crate::state::models::status::TAINTED,
            skip_destroy: row.skip_destroy,
        })
    }
}

/// The schema version of a resource schema (`{"version": n, "block": ...}`).
pub fn schema_version_of(schema: &serde_json::Value) -> Option<i32> {
    schema
        .get("version")
        .and_then(|v| v.as_i64())
        .and_then(|v| i32::try_from(v).ok())
}

/// The stored state in the provider's current schema: UpgradeResourceState when it was
/// written with an older schema version. Also returns the version to record for it when
/// the stored one is outdated or unknown (`None` when nothing needs saving).
pub async fn upgrade_stored(
    pm: &ProviderManager,
    provider_source: &str,
    resource_type: &str,
    stored: &StoredInstance,
    schema: Option<&serde_json::Value>,
) -> Result<(serde_json::Value, Option<i32>)> {
    let Some(current) = schema.and_then(schema_version_of) else {
        return Ok((stored.state.clone(), None));
    };
    // Unknown (written before oxid recorded versions): taken as current, recorded once saved
    let (from, record) = match stored.schema_version {
        Some(from) => (from, (from != current).then_some(current)),
        None => (current, Some(current)),
    };
    if from > current {
        anyhow::bail!(
            "the state was written by a newer version of the provider (resource schema version {}, \
             the installed provider has {}); use that provider version or newer",
            from,
            current
        );
    }
    // shortcut: OpenTofu calls UpgradeResourceState at the same version too (the provider may
    // fix the state up); oxid only removes what the schema no longer has, as OpenTofu does
    // first, since one call per stored object costs past the speed gate (design 0003, 6.2a).
    if from == current {
        let mut state = stored.state.clone();
        let ty = pm.resource_type(provider_source, resource_type).await?;
        crate::provider::protocol::current_stored_state(&mut state, &ty);
        return Ok((state, record));
    }
    let raw = serde_json::to_vec(&stored.state)?;
    let upgraded = pm
        .upgrade_resource_state(provider_source, resource_type, from.into(), &raw)
        .await?;
    debug!(resource_type, from, to = current, "Upgraded stored state");
    Ok((upgraded, record))
}

/// Refuse an apply-time provider plan that differs from the approved one: another action, or
/// a planned value that was known when the plan was approved and is now different (values
/// unknown then may be anything now). Nothing new starts after a refusal.
fn check_approved(
    address: &str,
    approved: &PlannedChange,
    action: &ResourceAction,
    planned: Option<&serde_json::Value>,
    // The resource schema's block: lists are then compared element by element
    block: Option<&serde_json::Value>,
) -> Result<()> {
    use super::unknown::{known_attr_matches, known_values_match};
    // As OpenTofu's checkPlannedChange: only Update -> NoOp is allowed (a planned replace that
    // is now an update is an error), and value mismatches are errors for legacy-SDK providers
    // too (their leniency is in other checks).
    // An update can turn out to change nothing: one of values unknown at plan time, or one
    // that only saves marks. The planned values below still have to agree.
    let action_ok = *action == approved.action
        || (approved.action == ResourceAction::Update && *action == ResourceAction::NoOp);
    let differing: Vec<String> = match (approved.planned_state.as_ref(), planned) {
        (Some(serde_json::Value::Object(a)), Some(serde_json::Value::Object(b))) => a
            .iter()
            .filter(|(k, v)| {
                !b.get(*k).is_some_and(|w| match block {
                    Some(block) => known_attr_matches(block, k, v, w),
                    None => known_values_match(v, w),
                })
            })
            .map(|(k, _)| k.clone())
            .collect(),
        (Some(a), Some(b)) if known_values_match(a, b) => Vec::new(),
        (None, None) => Vec::new(),
        _ => vec!["(the whole object)".to_string()],
    };
    if action_ok && differing.is_empty() {
        return Ok(());
    }
    crate::state::lock::request_stop();
    let why = match action_ok {
        // Names only: the values may be secrets.
        true => format!("planned values of {} differ", differing.join(", ")),
        false => format!("the action is now {:?}, not {:?}", action, approved.action),
    };
    anyhow::bail!(
        "{address}: the change differs from the approved plan ({why}), so nothing more is \
         applied; something changed since the plan (another run, or the infrastructure). \
         Re-run apply to review the new plan."
    )
}

/// The provider's RequiresReplace paths whose value differs between prior and planned (an
/// unknown counts as changed): providers may list unchanged ones (the AWS provider lists
/// `region` on a tags-only edit), and OpenTofu's plan() replaces only for changed ones.
/// A path missing on one side counts as null there; one missing on both (inside a null block)
/// is dropped, where OpenTofu reports an invalid plan; one this version cannot walk (a set
/// element, an unknown attribute) is kept.
pub fn replace_paths(
    prior: Option<&serde_json::Value>,
    planned: Option<&serde_json::Value>,
    requires_replace: &[String],
) -> Vec<String> {
    use super::unknown::contains_unknown;
    let (Some(prior), Some(planned)) = (prior, planned) else {
        return requires_replace.to_vec();
    };
    if requires_replace.is_empty() {
        return Vec::new();
    }
    fn at<'v>(
        v: &'v serde_json::Value,
        steps: &[serde_json::Value],
    ) -> Option<&'v serde_json::Value> {
        steps.iter().try_fold(v, |v, s| {
            // A dynamic value (written with its type) is looked into as its value.
            let v = crate::cty::json::wrapped_json(v).map_or(v, |(_, inner)| inner);
            match s {
                // Anything inside an unknown is unknown.
                _ if super::unknown::is_unknown(v) => Some(v),
                serde_json::Value::String(k) => v.get(k.as_str()),
                n => n.as_u64().and_then(|i| v.get(i as usize)),
            }
        })
    }
    requires_replace
        .iter()
        .filter(|path| {
            let (top, steps) = crate::cty::path::path_steps(path);
            let Some(mut steps) = steps else {
                return true;
            };
            steps.insert(0, serde_json::Value::String(top.to_string()));
            match (at(prior, &steps), at(planned, &steps)) {
                // Inside a null block or a missing element on both sides; an unknown attribute
                // name is kept, to be safe.
                (None, None) => prior.get(top).is_none() && planned.get(top).is_none(),
                // A value written with its type equals it written plain (an earlier
                // version's row), not written with another type.
                (old, new) => {
                    let new = new.unwrap_or(&serde_json::Value::Null);
                    let old = old.unwrap_or(&serde_json::Value::Null);
                    contains_unknown(new) || !same_values(old, new)
                }
            }
        })
        .cloned()
        .collect()
}

/// Whether two states hold the same values: a dynamic value written with its type is the same
/// as that value written plain, as a row saved by an earlier version holds it, so such a row
/// plans no change (with `-refresh=false`, where the prior state is the row as stored).
/// Values written with different types differ (`tolist` to `toset`), as in OpenTofu.
pub fn same_values(a: &serde_json::Value, b: &serde_json::Value) -> bool {
    a == b || crate::cty::json::same_json(a, b)
}

/// Determine what action to take based on prior and planned state.
pub fn determine_action(
    prior: Option<&serde_json::Value>,
    planned: Option<&serde_json::Value>,
    requires_replace: &[String],
) -> ResourceAction {
    match (prior, planned) {
        (None, Some(_)) => ResourceAction::Create,
        (Some(_), None) => ResourceAction::Delete,
        (Some(prior), Some(planned)) => {
            if same_values(prior, planned) {
                ResourceAction::NoOp
            } else if !requires_replace.is_empty() {
                ResourceAction::Replace
            } else {
                ResourceAction::Update
            }
        }
        (None, None) => ResourceAction::NoOp,
    }
}

#[cfg(test)]
mod tests {
    use super::marks_only_precise;

    /// Plan JSON's `configuration` with the schema's blocks: a single block is its body, a
    /// list block a list of bodies, `dynamic` blocks are left out, as `tofu show -json` writes
    /// them (vpc's `timeouts`, iam's `dynamic "statement"`).
    #[test]
    fn configuration_blocks_follow_the_schema() {
        use super::{argument_config_json, BlockShape};
        use serde_json::json;
        let ws = crate::hcl::parser::parse_hcl(
            r#"resource "x_r" "a" {
  timeouts { create = "5m" }
  rule { id = "r" }
  dynamic "statement" {
    for_each = []
    content { sid = "s" }
  }
}"#,
            std::path::Path::new("main.tf"),
        )
        .unwrap();
        let r = &ws.resources[0];
        let shape = |nesting| BlockShape {
            nesting,
            blocks: Default::default(),
        };
        let shapes = std::collections::BTreeMap::from([
            ("timeouts".to_string(), shape(1)),
            ("rule".to_string(), shape(2)),
            ("statement".to_string(), shape(2)),
        ]);
        let config =
            |k: &str| argument_config_json(&r.attributes[k], k, &r.block_paths, Some(&shapes));
        assert_eq!(
            config("timeouts"),
            json!({"create": {"constant_value": "5m"}})
        );
        assert_eq!(config("rule"), json!([{"id": {"constant_value": "r"}}]));
        assert!(config("statement").is_null());
    }

    /// `version_constraint` as OpenTofu's `VersionConstraintsString` writes it.
    #[test]
    fn version_constraints_are_written_as_opentofu_writes_them() {
        let ws = crate::hcl::parser::parse_hcl(
            r#"terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "6.32.1, ~> 6.2, >= 6.0" }
  }
}"#,
            std::path::Path::new("main.tf"),
        )
        .unwrap();
        assert_eq!(
            super::json_version_constraint(&ws, "registry.terraform.io/hashicorp/aws").as_deref(),
            Some(">= 6.0.0, ~> 6.2, 6.32.1")
        );
        let ws = crate::hcl::parser::parse_hcl(
            r#"terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "6.0.0, >= 6.0" }
  }
}"#,
            std::path::Path::new("main.tf"),
        )
        .unwrap();
        assert_eq!(
            super::json_version_constraint(&ws, "registry.terraform.io/hashicorp/aws").as_deref(),
            Some(">= 6.0.0, 6.0.0")
        );
        let ws = crate::hcl::parser::parse_hcl(
            r#"terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.2, >= 6.2, ~> 6.2.0, 6.2.0-beta1" }
  }
}"#,
            std::path::Path::new("main.tf"),
        )
        .unwrap();
        assert_eq!(
            super::json_version_constraint(&ws, "registry.terraform.io/hashicorp/aws").as_deref(),
            Some("6.2.0-beta1, >= 6.2.0, ~> 6.2.0, ~> 6.2")
        );
        assert_eq!(
            super::json_version_constraint(&ws, "registry.terraform.io/x/y"),
            None
        );
    }

    fn set(marks: &[&str]) -> std::collections::HashSet<String> {
        marks.iter().map(|m| m.to_string()).collect()
    }

    /// Marks re-saved quietly only make the stored ones precise; a part that becomes marked
    /// or unmarked as a whole stays a visible update.
    #[test]
    fn marks_made_precise_are_quiet() {
        // Rows written before design 0003's step 5: an inner mark added, a whole mark narrowed.
        assert!(marks_only_precise(
            &set(&["input"]),
            &set(&["input", "input[1]"])
        ));
        assert!(marks_only_precise(
            &set(&["triggers"]),
            &set(&[r#"triggers["a"]"#])
        ));
        // A value that becomes sensitive, or an attribute no longer marked: visible.
        assert!(!marks_only_precise(&set(&[]), &set(&[r#"triggers["a"]"#])));
        assert!(marks_only_precise(
            &set(&[r#"triggers["a"]"#]),
            &set(&["triggers"])
        ));
        assert!(!marks_only_precise(&set(&["triggers"]), &set(&[])));
        assert!(!marks_only_precise(
            &set(&["triggers", "input"]),
            &set(&["triggers"])
        ));
        assert!(!marks_only_precise(
            &set(&[r#"triggers["a"]"#]),
            &set(&[r#"triggers["b"]"#])
        ));
    }
}
