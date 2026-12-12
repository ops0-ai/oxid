use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use colored::Colorize;
use dashmap::DashMap;
use petgraph::graph::NodeIndex;
use tracing::{debug, info};

use crate::config::types::WorkspaceConfig;
use crate::dag::resource_graph::{self, DagNode};
use crate::dag::walker::{DagWalker, NodeExecutor, NodeResult, NodeStatus};
use crate::provider::manager::ProviderManager;
use crate::state::backend::StateBackend;

pub use super::eval::{
    attributes_to_json, build_variable_defaults, eval_expression, validate_locals, EvalContext,
    EvalScope,
};
use super::unknown::{contains_unknown, unknown_paths};

/// The action to take for a resource.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ResourceAction {
    Create,
    Update,
    Delete,
    Replace,
    Read,
    NoOp,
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
        }
    }
}

/// A planned change for a single resource.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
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
    /// Count index (0, 1, ...) or for_each key for indexed resources.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub index: Option<serde_json::Value>,
}

/// A planned output change.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct PlannedOutput {
    pub name: String,
    pub action: ResourceAction,
    pub value_known: bool,
}

/// Summary of a plan operation.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct PlanSummary {
    pub changes: Vec<PlannedChange>,
    pub outputs: Vec<PlannedOutput>,
    pub creates: usize,
    pub updates: usize,
    pub deletes: usize,
    pub replaces: usize,
    pub no_ops: usize,
    /// Variable values for JSON plan output.
    #[serde(default)]
    pub variables: std::collections::HashMap<String, serde_json::Value>,
    /// Terraform-compatible `configuration` section for JSON plan output.
    #[serde(default)]
    pub configuration: serde_json::Value,
}

impl std::fmt::Display for PlanSummary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.creates == 0 && self.updates == 0 && self.deletes == 0 && self.replaces == 0 {
            write!(f, "No changes.")
        } else {
            write!(
                f,
                "Plan: {} to add, {} to change, {} to destroy.",
                self.creates,
                self.updates + self.replaces,
                self.deletes
            )
        }
    }
}

/// Summary of an apply operation.
#[derive(Debug)]
pub struct ApplySummary {
    pub results: Vec<NodeResult>,
    pub added: usize,
    pub changed: usize,
    pub destroyed: usize,
    pub failed: usize,
    pub skipped: usize,
    pub elapsed_secs: u64,
    pub is_destroy: bool,
}

impl std::fmt::Display for ApplySummary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let action = if self.is_destroy { "Destroy" } else { "Apply" };
        let time = format_elapsed(self.elapsed_secs);
        if self.is_destroy {
            write!(
                f,
                "{} complete! Resources: {} destroyed",
                action, self.destroyed,
            )?;
        } else {
            write!(
                f,
                "{} complete! Resources: {} added, {} changed, {} destroyed",
                action, self.added, self.changed, self.destroyed,
            )?;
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
}

impl ResourceEngine {
    pub fn new(provider_manager: Arc<ProviderManager>, parallelism: usize) -> Self {
        Self {
            provider_manager,
            parallelism,
        }
    }

    /// Get a reference to the provider manager.
    pub fn provider_manager(&self) -> &ProviderManager {
        &self.provider_manager
    }

    /// Plan all resources in the workspace.
    /// When `refresh` is true, reads each resource from the cloud provider (detects drift, slower).
    /// When `refresh` is false, uses cached state from the database (fast).
    /// When `targets` is non-empty, only plan those resources and their transitive dependencies.
    pub async fn plan(
        &self,
        workspace: &WorkspaceConfig,
        backend: &dyn StateBackend,
        workspace_id: &str,
        refresh: bool,
        targets: &[String],
        destroy: bool,
    ) -> Result<PlanSummary> {
        let provider_map = build_provider_map(workspace);
        let var_defaults = build_variable_defaults(workspace)?;
        let (graph, _node_map) =
            resource_graph::build_resource_dag(workspace, &provider_map, &var_defaults)?;
        let scope = Arc::new(EvalScope::from_workspace(workspace).with_graph(&graph));

        // Ensure all providers are started and configured
        self.initialize_providers(workspace).await?;

        let pm = Arc::clone(&self.provider_manager);
        let ws_id = workspace_id.to_string();

        // Build target filter: targeted resources + all transitive dependencies
        let target_indices: Option<std::collections::HashSet<petgraph::graph::NodeIndex>> =
            if targets.is_empty() {
                None // No filter — plan everything
            } else {
                let mut included = std::collections::HashSet::new();
                // Find target nodes
                for idx in graph.node_indices() {
                    let addr = graph[idx].address();
                    let base = graph[idx].base_address();
                    if targets.iter().any(|t| addr == t || base == t) {
                        collect_dependencies(&graph, idx, &mut included);
                    }
                }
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

        // Pre-load existing resource states so cross-resource references resolve during plan
        let resource_states = Arc::new(DashMap::new());
        {
            let existing = backend
                .list_resources(
                    &ws_id,
                    &crate::state::models::ResourceFilter {
                        resource_type: None,
                        module_path: None,
                        status: None,
                        address_pattern: None,
                    },
                )
                .await?;
            for res in existing {
                if let Ok(attrs) = serde_json::from_str::<serde_json::Value>(&res.attributes_json) {
                    resource_states.insert(res.address.clone(), attrs);
                }
            }
        }

        let mut changes = Vec::new();
        let mut outputs = Vec::new();

        // Count resources for progress (only targeted ones if filtered)
        let total_resources = graph
            .node_indices()
            .filter(|&idx| !matches!(graph[idx], DagNode::Output { .. }))
            .filter(|idx| target_indices.as_ref().is_none_or(|t| t.contains(idx)))
            .count();
        let mut planned_count = 0;

        // Fail on cycles or bad references in locals before planning anything
        validate_locals(
            &EvalContext::with_states(var_defaults.clone(), Arc::clone(&resource_states))
                .with_scope(Arc::clone(&scope)),
        )?;

        // Plan in dependency order so each resource sees its dependencies' planned
        // state (including unknown computed attributes).
        for idx in resource_graph::topological_order(&graph)? {
            // Skip nodes not in target set; for outputs, include only if all
            // their dependencies (incoming edges) are in the target set.
            if let Some(ref targets) = target_indices {
                if matches!(graph[idx], DagNode::Output { .. }) {
                    let all_deps_included = graph
                        .neighbors_directed(idx, petgraph::Direction::Incoming)
                        .all(|dep| targets.contains(&dep));
                    let has_deps = graph
                        .neighbors_directed(idx, petgraph::Direction::Incoming)
                        .next()
                        .is_some();
                    if !has_deps || !all_deps_included {
                        continue;
                    }
                } else if !targets.contains(&idx) {
                    continue;
                }
            }
            let node = &graph[idx];
            match node {
                DagNode::Resource {
                    address,
                    resource_type,
                    provider_source,
                    config,
                    index,
                    ..
                } => {
                    planned_count += 1;
                    let status_msg = if refresh {
                        "Refreshing state..."
                    } else {
                        "Planning..."
                    };
                    println!(
                        "{}: {} [{}/{}]",
                        address,
                        status_msg.dimmed(),
                        planned_count,
                        total_resources,
                    );

                    let eval_ctx = EvalContext::with_states(
                        var_defaults.clone(),
                        Arc::clone(&resource_states),
                    )
                    .with_scope(Arc::clone(&scope))
                    .with_index(index.as_ref());

                    // Build the proposed config as JSON
                    let user_config = attributes_to_json(&config.attributes, &eval_ctx)
                        .with_context(|| format!("{}: invalid configuration", address))?;

                    // Build full config with all schema attributes for msgpack encoding
                    let config_json = if let Ok(Some(schema)) =
                        pm.get_resource_schema(provider_source, resource_type).await
                    {
                        build_full_resource_config(&user_config, &schema)
                    } else {
                        user_config.clone()
                    };

                    // Check if resource exists in state
                    let prior_state_raw = backend
                        .get_resource(&ws_id, address)
                        .await?
                        .map(|r| serde_json::from_str::<serde_json::Value>(&r.attributes_json))
                        .transpose()?;

                    // Pad prior_state with all schema attributes (provider requires all keys)
                    let prior_state_padded = if let Some(ref prior) = prior_state_raw {
                        if let Ok(Some(ref schema)) =
                            pm.get_resource_schema(provider_source, resource_type).await
                        {
                            Some(build_full_resource_config(prior, schema))
                        } else {
                            prior_state_raw.clone()
                        }
                    } else {
                        None
                    };

                    // Refresh: call ReadResource to get actual cloud state.
                    // Plan never writes state.
                    let prior_state = if refresh {
                        if let Some(ref padded) = prior_state_padded {
                            match pm
                                .read_resource(provider_source, resource_type, padded)
                                .await
                                .with_context(|| format!("{}: refreshing state failed", address))?
                            {
                                Some(refreshed) => {
                                    resource_states.insert(address.clone(), refreshed.clone());
                                    Some(refreshed)
                                }
                                None => {
                                    // Gone outside oxid: plan a create; apply's create
                                    // path overwrites the stale state row.
                                    info!(address = %address, "Resource no longer exists, planning create");
                                    resource_states.remove(address);
                                    None
                                }
                            }
                        } else {
                            None
                        }
                    } else {
                        // --refresh=false: use cached state from DB directly
                        if let Some(ref padded) = prior_state_padded {
                            resource_states.insert(address.clone(), padded.clone());
                        }
                        prior_state_padded.clone()
                    };

                    // In destroy mode, propose null (delete) for resources that exist;
                    // skip resources that don't exist in state.
                    if destroy && prior_state.is_none() {
                        continue;
                    }
                    let proposed_new = if destroy {
                        None
                    } else {
                        Some(match prior_state {
                            Some(ref prior) => proposed_state(
                                pm.get_resource_schema(provider_source, resource_type)
                                    .await
                                    .ok()
                                    .flatten()
                                    .as_ref(),
                                prior,
                                &config_json,
                                &config.lifecycle.ignore_changes,
                            ),
                            None => config_json.clone(),
                        })
                    };

                    let plan_result = pm
                        .plan_resource(
                            provider_source,
                            resource_type,
                            prior_state.as_ref(),
                            proposed_new.as_ref(),
                            &config_json,
                        )
                        .await
                        .with_context(|| {
                            format!("{}: provider failed to plan the change", address)
                        })?;

                    let action = if destroy && prior_state.is_some() {
                        ResourceAction::Delete
                    } else {
                        determine_action(
                            prior_state.as_ref(),
                            plan_result.planned_state.as_ref(),
                            &plan_result.requires_replace,
                        )
                    };
                    check_prevent_destroy(address, &action, &config.lifecycle)?;

                    // A replacement is a new object: plan it as a create so computed
                    // attributes (e.g. id) are unknown, not the old object's values.
                    let mut plan_result = plan_result;
                    if action == ResourceAction::Replace {
                        plan_result.planned_state = pm
                            .plan_resource(
                                provider_source,
                                resource_type,
                                None,
                                Some(&config_json),
                                &config_json,
                            )
                            .await
                            .with_context(|| {
                                format!("{}: provider failed to plan the replacement", address)
                            })?
                            .planned_state;
                    }

                    // Dependents planned later see this resource's planned values
                    if !destroy {
                        if let Some(ref planned) = plan_result.planned_state {
                            resource_states.insert(address.clone(), planned.clone());
                        }
                    }

                    changes.push(PlannedChange {
                        address: address.clone(),
                        action,
                        resource_type: resource_type.clone(),
                        provider_source: provider_source.clone(),
                        planned_state: plan_result.planned_state,
                        prior_state,
                        user_config: Some(user_config),
                        requires_replace: plan_result.requires_replace,
                        planned_private: plan_result.planned_private,
                        index: resource_index_to_json(index.as_ref()),
                    });
                }
                DagNode::DataSource {
                    address,
                    resource_type,
                    provider_source,
                    config,
                    index,
                    ..
                } => {
                    planned_count += 1;

                    // --refresh=false: skip data source cloud reads, use cached state
                    if !refresh {
                        // Check if we already have cached state for this data source
                        if let Some(cached) = resource_states.get(address) {
                            println!(
                                "{}: {} [{}/{}]",
                                address,
                                "Using cached state".dimmed(),
                                planned_count,
                                total_resources,
                            );
                            changes.push(PlannedChange {
                                address: address.clone(),
                                action: ResourceAction::Read,
                                resource_type: resource_type.clone(),
                                provider_source: provider_source.clone(),
                                planned_state: Some(cached.clone()),
                                prior_state: None,
                                user_config: None,
                                requires_replace: vec![],
                                planned_private: vec![],
                                index: resource_index_to_json(index.as_ref()),
                            });
                        } else {
                            println!(
                                "{}: {} [{}/{}]",
                                address,
                                "Skipped (no cached state, use --refresh to read)".dimmed(),
                                planned_count,
                                total_resources,
                            );
                        }
                        continue;
                    }

                    let ds_eval_ctx = EvalContext::with_states(
                        var_defaults.clone(),
                        Arc::clone(&resource_states),
                    )
                    .with_scope(Arc::clone(&scope))
                    .with_index(index.as_ref());
                    let user_config = attributes_to_json(&config.attributes, &ds_eval_ctx)
                        .with_context(|| format!("{}: invalid configuration", address))?;

                    // Config depends on values known only after apply: read during apply
                    if contains_unknown(&user_config) {
                        println!(
                            "{}: {} [{}/{}]",
                            address,
                            "Will be read during apply (config depends on unknown values)".dimmed(),
                            planned_count,
                            total_resources,
                        );
                        resource_states.remove(address);
                        changes.push(PlannedChange {
                            address: address.clone(),
                            action: ResourceAction::Read,
                            resource_type: resource_type.clone(),
                            provider_source: provider_source.clone(),
                            planned_state: None,
                            prior_state: None,
                            user_config: Some(user_config),
                            requires_replace: vec![],
                            planned_private: vec![],
                            index: resource_index_to_json(index.as_ref()),
                        });
                        continue;
                    }

                    println!(
                        "{}: {} [{}/{}]",
                        address,
                        "Reading...".cyan(),
                        planned_count,
                        total_resources,
                    );

                    // Build full config with all schema attributes
                    let config_json = if let Ok(Some(schema)) = pm
                        .get_data_source_schema(provider_source, resource_type)
                        .await
                    {
                        build_full_resource_config(&user_config, &schema)
                    } else {
                        user_config.clone()
                    };

                    let read_start = std::time::Instant::now();
                    let data_state = pm
                        .read_data_source(provider_source, resource_type, &config_json)
                        .await
                        .with_context(|| format!("{}: reading data source failed", address))?;
                    let elapsed = read_start.elapsed().as_secs();
                    let id_str = data_state
                        .get("id")
                        .and_then(|v| v.as_str())
                        .map(|id| format!(" [id={}]", id))
                        .unwrap_or_default();
                    println!(
                        "{}: {} after {}s{}",
                        address,
                        "Read complete".green(),
                        elapsed,
                        id_str,
                    );
                    resource_states.insert(address.clone(), data_state.clone());

                    changes.push(PlannedChange {
                        address: address.clone(),
                        action: ResourceAction::Read,
                        resource_type: resource_type.clone(),
                        provider_source: provider_source.clone(),
                        planned_state: Some(data_state),
                        prior_state: None,
                        user_config: Some(user_config),
                        requires_replace: vec![],
                        planned_private: vec![],
                        index: resource_index_to_json(index.as_ref()),
                    });
                }
                DagNode::Output { ref name, .. } => {
                    outputs.push(PlannedOutput {
                        name: name.clone(),
                        action: ResourceAction::Create,
                        value_known: false,
                    });
                }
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

        let creates = changes
            .iter()
            .filter(|c| c.action == ResourceAction::Create)
            .count();
        let updates = changes
            .iter()
            .filter(|c| c.action == ResourceAction::Update)
            .count();
        let deletes = changes
            .iter()
            .filter(|c| c.action == ResourceAction::Delete)
            .count();
        let replaces = changes
            .iter()
            .filter(|c| c.action == ResourceAction::Replace)
            .count();
        let no_ops = changes
            .iter()
            .filter(|c| c.action == ResourceAction::NoOp)
            .count();

        // Build variables map from workspace config (resolved defaults)
        let mut variables = std::collections::HashMap::new();
        for var in &workspace.variables {
            let value = var_defaults
                .get(&var.name)
                .cloned()
                .unwrap_or(serde_json::Value::Null);
            variables.insert(var.name.clone(), serde_json::json!({"value": value}));
        }

        let configuration = build_plan_configuration(workspace, &var_defaults);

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

        Ok(PlanSummary {
            changes,
            outputs,
            creates,
            updates,
            deletes,
            replaces,
            no_ops,
            variables,
            configuration,
        })
    }

    /// Apply all planned changes using the event-driven DAG walker.
    pub async fn apply(
        &self,
        workspace: &WorkspaceConfig,
        backend: Arc<dyn StateBackend>,
        workspace_id: &str,
        plan: &PlanSummary,
    ) -> Result<ApplySummary> {
        let provider_map = build_provider_map(workspace);
        let var_defaults = build_variable_defaults(workspace)?;
        let (graph, _node_map) =
            resource_graph::build_resource_dag(workspace, &provider_map, &var_defaults)?;
        let scope = Arc::new(EvalScope::from_workspace(workspace).with_graph(&graph));

        let pm = Arc::clone(&self.provider_manager);
        let ws_id = workspace_id.to_string();
        let backend_clone = Arc::clone(&backend);
        // Shared map of completed resource states for cross-resource reference resolution.
        // As each resource completes, its new state is inserted here so dependents can
        // resolve references like `aws_s3_bucket.public_scripts.id`.
        let resource_states: Arc<DashMap<String, serde_json::Value>> = Arc::new(DashMap::new());

        // Build a map of addresses that have actual changes (non-NoOp) with their action
        let changed_addresses: Arc<std::collections::HashMap<String, String>> = Arc::new(
            plan.changes
                .iter()
                .filter(|c| c.action != ResourceAction::NoOp)
                .map(|c| (c.address.clone(), format!("{}", c.action)))
                .collect(),
        );

        // Clone for the walker (closure captures the original)
        let changed_for_walker = Arc::clone(&changed_addresses);

        // Create the node executor closure
        let executor: NodeExecutor = Box::new(move |_idx: NodeIndex, node: DagNode| {
            let pm = Arc::clone(&pm);
            let ws_id = ws_id.clone();
            let backend = Arc::clone(&backend_clone);
            let resource_states = Arc::clone(&resource_states);
            let var_defaults = var_defaults.clone();
            let scope = Arc::clone(&scope);
            let changed_addresses = Arc::clone(&changed_addresses);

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
                        let eval_ctx = EvalContext::with_states(
                            var_defaults.clone(),
                            Arc::clone(&resource_states),
                        )
                        .with_scope(scope)
                        .with_index(index.as_ref());
                        // Skip unchanged resources — just load their state for dependents
                        let Some(planned_action) = changed_addresses.get(address) else {
                            if let Some(existing) = backend.get_resource(&ws_id, address).await? {
                                let state: serde_json::Value =
                                    serde_json::from_str(&existing.attributes_json)?;
                                resource_states.insert(address.clone(), state.clone());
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

                        let user_config = attributes_to_json(&config.attributes, &eval_ctx)
                            .with_context(|| format!("{}: invalid configuration", address))?;
                        ensure_known(address, "configuration", &user_config)?;

                        // Build full config with all schema attributes for msgpack encoding
                        let config_json = if let Ok(Some(schema)) =
                            pm.get_resource_schema(provider_source, resource_type).await
                        {
                            build_full_resource_config(&user_config, &schema)
                        } else {
                            user_config
                        };

                        // Get prior state from database. A planned create ignores any
                        // stale row (the object vanished during refresh); the upsert
                        // below overwrites it.
                        let prior_state_raw = if planned_action == "+" {
                            None
                        } else {
                            backend
                                .get_resource(&ws_id, address)
                                .await?
                                .map(|r| {
                                    serde_json::from_str::<serde_json::Value>(&r.attributes_json)
                                })
                                .transpose()?
                        };

                        // Pad prior_state with all schema attributes (provider requires all keys)
                        let prior_state = if let Some(ref prior) = prior_state_raw {
                            if let Ok(Some(ref schema)) =
                                pm.get_resource_schema(provider_source, resource_type).await
                            {
                                Some(build_full_resource_config(prior, schema))
                            } else {
                                prior_state_raw.clone()
                            }
                        } else {
                            None
                        };

                        let proposed = match prior_state {
                            Some(ref prior) => proposed_state(
                                pm.get_resource_schema(provider_source, resource_type)
                                    .await
                                    .ok()
                                    .flatten()
                                    .as_ref(),
                                prior,
                                &config_json,
                                &config.lifecycle.ignore_changes,
                            ),
                            None => config_json.clone(),
                        };

                        // Plan
                        let plan_result = pm
                            .plan_resource(
                                provider_source,
                                resource_type,
                                prior_state.as_ref(),
                                Some(&proposed),
                                &config_json,
                            )
                            .await
                            .with_context(|| {
                                format!("{}: provider failed to plan the change", address)
                            })?;

                        // If prior state exists and planned state matches it, no changes needed.
                        // Skip apply entirely and just populate the shared state map.
                        if let Some(ref prior) = prior_state {
                            if plan_result.planned_state.as_ref() == Some(prior)
                                && plan_result.requires_replace.is_empty()
                            {
                                resource_states.insert(address.clone(), prior.clone());
                                return Ok(Some(prior.clone()));
                            }
                        }

                        // Old object to destroy after the replacement is saved
                        // (create_before_destroy).
                        let mut destroy_after: Option<serde_json::Value> = None;

                        let apply_result = match prior_state {
                            Some(ref prior) if !plan_result.requires_replace.is_empty() => {
                                check_prevent_destroy(
                                    address,
                                    &ResourceAction::Replace,
                                    &config.lifecycle,
                                )?;
                                if config.lifecycle.create_before_destroy {
                                    info!(
                                        address = %address,
                                        replace_fields = ?plan_result.requires_replace,
                                        "Resource requires replacement — creating new, then destroying old"
                                    );
                                    destroy_after = Some(prior.clone());
                                    create_instance(
                                        &pm,
                                        provider_source,
                                        resource_type,
                                        &config_json,
                                    )
                                    .await
                                    .with_context(|| {
                                        format!("{}: creating replacement failed", address)
                                    })?
                                } else {
                                    info!(
                                        address = %address,
                                        replace_fields = ?plan_result.requires_replace,
                                        "Resource requires replacement — destroying old, creating new"
                                    );
                                    destroy_instance(
                                        &pm,
                                        provider_source,
                                        resource_type,
                                        prior,
                                        &config_json,
                                    )
                                    .await
                                    .with_context(|| {
                                        format!("{}: destroying old object failed", address)
                                    })?;
                                    info!(address = %address, "Old resource destroyed");
                                    let _ = backend
                                        .record_resource_history(
                                            &ws_id,
                                            address,
                                            "replace-destroy",
                                            None,
                                            None,
                                        )
                                        .await;
                                    backend.delete_resource(&ws_id, address).await.ok();
                                    create_instance(
                                        &pm,
                                        provider_source,
                                        resource_type,
                                        &config_json,
                                    )
                                    .await
                                    .with_context(|| {
                                        format!("{}: creating replacement failed", address)
                                    })?
                                }
                            }
                            _ => {
                                // Normal apply (create or in-place update)
                                pm.apply_resource(
                                    provider_source,
                                    resource_type,
                                    prior_state.as_ref(),
                                    plan_result.planned_state.as_ref(),
                                    &config_json,
                                    &plan_result.planned_private,
                                )
                                .await
                                .with_context(|| format!("{}: apply failed", address))?
                            }
                        };

                        // Store the new state in both the database and the shared map
                        if let Some(ref new_state) = apply_result.new_state {
                            // Insert into shared resource states for dependent resources
                            resource_states.insert(address.clone(), new_state.clone());

                            let mut resource_state = crate::state::models::ResourceState::new(
                                &ws_id,
                                resource_type,
                                &config.name,
                                address,
                            );
                            resource_state.provider_source = provider_source.to_string();
                            resource_state.status = "created".to_string();
                            resource_state.attributes_json = serde_json::to_string(new_state)?;
                            resource_state.index_key = match index {
                                Some(crate::config::types::ResourceIndex::Count(i)) => {
                                    Some(i.to_string())
                                }
                                Some(crate::config::types::ResourceIndex::ForEach(k, _)) => {
                                    Some(k.clone())
                                }
                                None => None,
                            };

                            backend.upsert_resource(&resource_state).await?;

                            // Record change in history
                            let action = if prior_state.is_some() {
                                "update"
                            } else {
                                "create"
                            };
                            let _ = backend
                                .record_resource_history(
                                    &ws_id,
                                    address,
                                    action,
                                    Some(&resource_state.attributes_json),
                                    None,
                                )
                                .await;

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
                        }

                        // create_before_destroy: the replacement is saved; now remove the old object
                        if let Some(old) = destroy_after {
                            let destroyed = destroy_instance(
                                &pm,
                                provider_source,
                                resource_type,
                                &old,
                                &config_json,
                            )
                            .await;
                            if destroyed.is_err() {
                                // Keep the old object's attributes discoverable (no deposed state yet)
                                let _ = backend
                                    .record_resource_history(
                                        &ws_id,
                                        address,
                                        "deposed",
                                        Some(&serde_json::to_string(&old)?),
                                        None,
                                    )
                                    .await;
                            }
                            destroyed.with_context(|| {
                                    format!(
                                        "{}: replacement was created and saved, but destroying the old object failed; it must be removed manually (its attributes are in resource history as `deposed`)",
                                        address
                                    )
                                })?;
                            info!(address = %address, "Old resource destroyed");
                            let _ = backend
                                .record_resource_history(
                                    &ws_id,
                                    address,
                                    "replace-destroy",
                                    None,
                                    None,
                                )
                                .await;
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
                        ref index,
                        ..
                    } => {
                        let eval_ctx = EvalContext::with_states(
                            var_defaults.clone(),
                            Arc::clone(&resource_states),
                        )
                        .with_scope(scope)
                        .with_index(index.as_ref());
                        let user_config = attributes_to_json(&config.attributes, &eval_ctx)
                            .with_context(|| format!("{}: invalid configuration", address))?;
                        ensure_known(address, "configuration", &user_config)?;

                        // Build full config with all schema attributes
                        let config_json = if let Ok(Some(schema)) = pm
                            .get_data_source_schema(provider_source, resource_type)
                            .await
                        {
                            build_full_resource_config(&user_config, &schema)
                        } else {
                            user_config
                        };

                        let state = pm
                            .read_data_source(provider_source, resource_type, &config_json)
                            .await
                            .with_context(|| format!("{}: reading data source failed", address))?;
                        // Store data source state for dependent resources
                        resource_states.insert(address.clone(), state.clone());
                        Ok(Some(state))
                    }
                    DagNode::Output { .. } => {
                        // Outputs are evaluated after all resources
                        Ok(None)
                    }
                }
            })
        });

        let walker = DagWalker::new(self.parallelism);
        let start = std::time::Instant::now();
        let results = walker
            .walk_with_filter(
                &graph,
                Arc::new(executor),
                crate::dag::walker::WalkMode::Apply,
                Some(changed_for_walker),
            )
            .await?;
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
        let (mut added, mut changed, mut destroyed) = (0, 0, 0);
        for r in results.iter().filter(|r| r.status == NodeStatus::Succeeded) {
            match plan
                .changes
                .iter()
                .find(|c| c.address == r.address)
                .map(|c| &c.action)
            {
                Some(ResourceAction::Create) | Some(ResourceAction::Replace) => added += 1,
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

        Ok(ApplySummary {
            results,
            added,
            changed,
            destroyed,
            failed,
            skipped,
            elapsed_secs,
            is_destroy: false,
        })
    }

    /// Destroy resources in reverse dependency order.
    pub async fn destroy(
        &self,
        workspace: &WorkspaceConfig,
        backend: Arc<dyn StateBackend>,
        workspace_id: &str,
    ) -> Result<ApplySummary> {
        let provider_map = build_provider_map(workspace);
        let var_defaults = build_variable_defaults(workspace)?;
        let (graph, _node_map) =
            resource_graph::build_resource_dag(workspace, &provider_map, &var_defaults)?;
        let scope = Arc::new(EvalScope::from_workspace(workspace).with_graph(&graph));

        // Current state, for prevent_destroy and for evaluating configs that
        // reference other resources.
        let resource_states: Arc<DashMap<String, serde_json::Value>> = Arc::new(DashMap::new());
        for res in backend
            .list_resources(
                workspace_id,
                &crate::state::models::ResourceFilter::default(),
            )
            .await?
        {
            if let Ok(attrs) = serde_json::from_str::<serde_json::Value>(&res.attributes_json) {
                resource_states.insert(res.address.clone(), attrs);
            }
        }
        for idx in graph.node_indices() {
            if let DagNode::Resource {
                address, config, ..
            } = &graph[idx]
            {
                if resource_states.contains_key(address) {
                    check_prevent_destroy(address, &ResourceAction::Delete, &config.lifecycle)?;
                }
            }
        }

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

        let pm = Arc::clone(&self.provider_manager);
        let ws_id = workspace_id.to_string();
        let backend_clone = Arc::clone(&backend);

        self.initialize_providers(workspace).await?;

        let executor: NodeExecutor = Box::new(move |_idx: NodeIndex, node: DagNode| {
            let pm = Arc::clone(&pm);
            let ws_id = ws_id.clone();
            let backend = Arc::clone(&backend_clone);
            let var_defaults = var_defaults.clone();
            let scope = Arc::clone(&scope);
            let resource_states = Arc::clone(&resource_states);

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
                        let eval_ctx =
                            EvalContext::with_states(var_defaults.clone(), resource_states)
                                .with_scope(scope)
                                .with_index(index.as_ref());
                        // Get current state
                        let current_state_raw = backend
                            .get_resource(&ws_id, address)
                            .await?
                            .map(|r| serde_json::from_str::<serde_json::Value>(&r.attributes_json))
                            .transpose()?;

                        if current_state_raw.is_none() {
                            debug!(address = %address, "Resource not in state, skipping destroy");
                            return Ok(None);
                        }

                        // Pad current_state with all schema attributes (provider requires all keys)
                        let current_state = if let Some(ref raw) = current_state_raw {
                            if let Ok(Some(ref schema)) =
                                pm.get_resource_schema(provider_source, resource_type).await
                            {
                                Some(build_full_resource_config(raw, schema))
                            } else {
                                current_state_raw.clone()
                            }
                        } else {
                            None
                        };

                        // Values not in state (e.g. data sources) are sent as null for a delete
                        let user_config = super::unknown::strip_unknowns(
                            &attributes_to_json(&config.attributes, &eval_ctx)
                                .with_context(|| format!("{}: invalid configuration", address))?,
                        );

                        // Build full config with all schema attributes for msgpack encoding
                        let config_json = if let Ok(Some(schema)) =
                            pm.get_resource_schema(provider_source, resource_type).await
                        {
                            build_full_resource_config(&user_config, &schema)
                        } else {
                            user_config
                        };

                        // Plan destroy (proposed_new_state = null)
                        let plan_result = pm
                            .plan_resource(
                                provider_source,
                                resource_type,
                                current_state.as_ref(),
                                None, // null planned state = destroy
                                &config_json,
                            )
                            .await?;

                        // Apply destroy
                        let _apply_result = pm
                            .apply_resource(
                                provider_source,
                                resource_type,
                                current_state.as_ref(),
                                None, // null planned state = destroy
                                &config_json,
                                &plan_result.planned_private,
                            )
                            .await?;

                        // Remove from state
                        backend.delete_resource(&ws_id, address).await?;

                        // Record deletion in history
                        let _ = backend
                            .record_resource_history(&ws_id, address, "delete", None, None)
                            .await;

                        // Return the prior state's ID so the walker can display it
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

                        let resource_id = current_state
                            .as_ref()
                            .and_then(|s| s.get("id"))
                            .and_then(|v| v.as_str())
                            .map(|id| serde_json::json!({"id": id}));
                        Ok(resource_id)
                    }
                    _ => Ok(None),
                }
            })
        });

        let walker = DagWalker::new(self.parallelism);
        let start = std::time::Instant::now();
        let results = walker
            .walk(
                &reverse_graph,
                Arc::new(executor),
                crate::dag::walker::WalkMode::Destroy,
            )
            .await?;
        let elapsed_secs = start.elapsed().as_secs();

        // Count only actual resources (not outputs or data sources)
        let destroyed = results
            .iter()
            .filter(|r| {
                r.status == NodeStatus::Succeeded
                    && r.address.contains('.')
                    && !r.address.starts_with("data.")
            })
            .count();
        let failed = results
            .iter()
            .filter(|r| matches!(r.status, NodeStatus::Failed(_)))
            .count();
        let skipped = results
            .iter()
            .filter(|r| matches!(r.status, NodeStatus::Skipped(_)))
            .count();

        Ok(ApplySummary {
            results,
            added: 0,
            changed: 0,
            destroyed,
            failed,
            skipped,
            elapsed_secs,
            is_destroy: true,
        })
    }

    /// Initialize all providers referenced in the workspace.
    pub async fn initialize_providers(&self, workspace: &WorkspaceConfig) -> Result<()> {
        // Build variable defaults map for resolving var.xxx / local.xxx references
        let var_defaults = build_variable_defaults(workspace)?;
        let ctx = EvalContext::plan_only(var_defaults)
            .with_scope(Arc::new(EvalScope::from_workspace(workspace)));

        for provider in &workspace.providers {
            let version = provider.version_constraint.as_deref().unwrap_or(">= 0.0.0");

            info!(
                provider = %provider.source,
                version = %version,
                "Initializing provider"
            );

            self.provider_manager
                .get_connection(&provider.source, version)
                .await
                .context(format!("Failed to initialize provider {}", provider.source))?;

            // Get schema so we know all provider config attributes (required for cty msgpack)
            let schema = self
                .provider_manager
                .get_schema(&provider.source, version)
                .await
                .context(format!(
                    "Failed to get schema for provider {}",
                    provider.source
                ))?;

            // Build full provider config with all attributes (unset ones as null)
            let user_config = attributes_to_json(&provider.config, &ctx).with_context(|| {
                format!("provider \"{}\": invalid configuration", provider.name)
            })?;
            let full_config =
                build_full_provider_config(&user_config, &schema).with_context(|| {
                    format!("provider \"{}\": invalid configuration", provider.name)
                })?;
            info!(
                "Configuring provider with {} attributes",
                full_config.as_object().map(|m| m.len()).unwrap_or(0)
            );

            self.provider_manager
                .configure_provider(&provider.source, &full_config)
                .await
                .context(format!("Failed to configure provider {}", provider.source))?;
        }

        // Providers used by resources but without a `provider` block get an empty config
        let provider_map = build_provider_map(workspace);
        let mut implicit: Vec<String> = Vec::new();
        for r in workspace.resources.iter().chain(&workspace.data_sources) {
            let local_name = resource_graph::provider_local_name(r);
            if workspace.providers.iter().any(|p| p.name == local_name) {
                continue;
            }
            let source = resource_graph::resolve_provider_source(r, &provider_map);
            if !implicit.contains(&source) {
                implicit.push(source);
            }
        }
        for source in implicit {
            if source == "hashicorp/terraform" {
                anyhow::bail!(
                    "the built-in `terraform` provider (terraform_data, terraform_remote_state) is not supported yet"
                );
            }
            let version = workspace
                .terraform_settings
                .as_ref()
                .and_then(|tf| {
                    tf.required_providers
                        .values()
                        .find(|r| r.source == source)
                        .and_then(|r| r.version.clone())
                })
                .unwrap_or_else(|| ">= 0.0.0".to_string());
            info!(provider = %source, version = %version, "Initializing provider (no provider block)");
            self.provider_manager
                .get_connection(&source, &version)
                .await
                .context(format!("Failed to initialize provider {}", source))?;
            let schema = self
                .provider_manager
                .get_schema(&source, &version)
                .await
                .context(format!("Failed to get schema for provider {}", source))?;
            let full_config = build_full_provider_config(&serde_json::json!({}), &schema)?;
            self.provider_manager
                .configure_provider(&source, &full_config)
                .await
                .context(format!("Failed to configure provider {}", source))?;
        }

        Ok(())
    }

    /// Stop all running providers.
    pub async fn shutdown(&self) -> Result<()> {
        self.provider_manager.stop_all().await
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
    var_defaults: &HashMap<String, serde_json::Value>,
) -> serde_json::Value {
    // --- Provider configs ---
    let mut provider_config = serde_json::Map::new();
    for provider in &workspace.providers {
        let full_name = if provider.source.contains('/')
            && !provider.source.contains("registry.terraform.io")
        {
            format!("registry.terraform.io/{}", provider.source)
        } else {
            provider.source.clone()
        };
        let mut expressions = serde_json::Map::new();
        for (key, expr) in &provider.config {
            expressions.insert(key.clone(), expr_to_config_json(expr));
        }
        let key = if let Some(ref alias) = provider.alias {
            format!("{}.{}", provider.name, alias)
        } else {
            provider.name.clone()
        };
        provider_config.insert(
            key,
            serde_json::json!({
                "name": provider.name,
                "full_name": full_name,
                "expressions": expressions
            }),
        );
    }

    // --- Variables ---
    let mut variables = serde_json::Map::new();
    for var in &workspace.variables {
        let mut var_obj = serde_json::Map::new();
        if let Some(ref desc) = var.description {
            var_obj.insert("description".into(), serde_json::json!(desc));
        }
        if let Some(default) = var_defaults.get(&var.name) {
            var_obj.insert("default".into(), default.clone());
        }
        if var.sensitive {
            var_obj.insert("sensitive".into(), serde_json::json!(true));
        }
        variables.insert(var.name.clone(), serde_json::Value::Object(var_obj));
    }

    // --- Resources ---
    let mut resources = Vec::new();
    for resource in &workspace.resources {
        let provider_key = resource
            .provider_ref
            .as_deref()
            .unwrap_or_else(|| resource.resource_type.split('_').next().unwrap_or("aws"));
        let mut expressions = serde_json::Map::new();
        for (key, expr) in &resource.attributes {
            expressions.insert(key.clone(), expr_to_config_json(expr));
        }
        let mut entry = serde_json::json!({
            "address": format!("{}.{}", resource.resource_type, resource.name),
            "mode": "managed",
            "type": resource.resource_type,
            "name": resource.name,
            "provider_config_key": provider_key,
            "expressions": expressions,
            "schema_version": 0
        });
        if let Some(ref count_expr) = resource.count {
            entry["count_expression"] = expr_to_config_json(count_expr);
        }
        if let Some(ref each_expr) = resource.for_each {
            entry["for_each_expression"] = expr_to_config_json(each_expr);
        }
        if !resource.depends_on.is_empty() {
            entry["depends_on"] = serde_json::json!(resource.depends_on);
        }
        resources.push(entry);
    }

    // --- Data sources ---
    for ds in &workspace.data_sources {
        let provider_key = ds
            .provider_ref
            .as_deref()
            .unwrap_or_else(|| ds.resource_type.split('_').next().unwrap_or("aws"));
        let mut expressions = serde_json::Map::new();
        for (key, expr) in &ds.attributes {
            expressions.insert(key.clone(), expr_to_config_json(expr));
        }
        resources.push(serde_json::json!({
            "address": format!("data.{}.{}", ds.resource_type, ds.name),
            "mode": "data",
            "type": ds.resource_type,
            "name": ds.name,
            "provider_config_key": provider_key,
            "expressions": expressions,
            "schema_version": 0
        }));
    }

    serde_json::json!({
        "provider_config": provider_config,
        "root_module": {
            "resources": resources,
            "variables": variables
        }
    })
}

/// Convert a literal Value to Terraform config JSON, detecting `${var.xxx}` references.
fn value_to_config_json(val: &crate::config::types::Value) -> serde_json::Value {
    use crate::config::types::Value;
    match val {
        Value::String(s) => {
            // Detect "${var.name}" or "${resource.name.attr}" patterns
            let refs = extract_interpolation_refs(s);
            if refs.is_empty() {
                serde_json::json!({"constant_value": s})
            } else {
                serde_json::json!({"references": refs})
            }
        }
        Value::Map(entries) => {
            let mut block = serde_json::Map::new();
            for (k, v) in entries {
                block.insert(k.clone(), value_to_config_json(v));
            }
            serde_json::json!([serde_json::Value::Object(block)])
        }
        Value::List(items) if items.iter().all(|i| matches!(i, Value::Map(_))) => {
            let blocks: Vec<serde_json::Value> = items
                .iter()
                .map(|item| {
                    if let Value::Map(entries) = item {
                        let mut block = serde_json::Map::new();
                        for (k, v) in entries {
                            block.insert(k.clone(), value_to_config_json(v));
                        }
                        serde_json::Value::Object(block)
                    } else {
                        serde_json::json!({})
                    }
                })
                .collect();
            serde_json::Value::Array(blocks)
        }
        Value::List(items) => {
            // Check if any list items contain references
            let mut all_refs = Vec::new();
            for item in items {
                if let Value::String(s) = item {
                    all_refs.extend(extract_interpolation_refs(s));
                }
            }
            if all_refs.is_empty() {
                serde_json::json!({"constant_value": val.to_json()})
            } else {
                serde_json::json!({"references": all_refs})
            }
        }
        Value::Expr(expr) => expr_to_config_json(expr),
        _ => serde_json::json!({"constant_value": val.to_json()}),
    }
}

/// Extract variable/resource references from `${...}` interpolation patterns in a string.
fn extract_interpolation_refs(s: &str) -> Vec<String> {
    let mut refs = Vec::new();
    let mut rest = s;
    while let Some(start) = rest.find("${") {
        let after = &rest[start + 2..];
        if let Some(end) = after.find('}') {
            let inner = after[..end].trim();
            if !inner.is_empty() {
                refs.push(inner.to_string());
            }
            rest = &after[end + 1..];
        } else {
            break;
        }
    }
    refs
}

/// Convert a config Expression to Terraform JSON config format.
/// Literals → `{"constant_value": ...}`, References → `{"references": [...]}`.
fn expr_to_config_json(expr: &crate::config::types::Expression) -> serde_json::Value {
    use crate::config::types::{Expression, TemplatePart, Value};
    match expr {
        Expression::Literal(val) => match val {
            // Nested blocks (maps) → array of expression objects
            Value::Map(entries) => {
                let mut block = serde_json::Map::new();
                for (k, v) in entries {
                    block.insert(k.clone(), value_to_config_json(v));
                }
                serde_json::json!([serde_json::Value::Object(block)])
            }
            // Lists of maps → array of block expression objects
            Value::List(items) if items.iter().all(|i| matches!(i, Value::Map(_))) => {
                let blocks: Vec<serde_json::Value> = items
                    .iter()
                    .map(|item| {
                        if let Value::Map(entries) = item {
                            let mut block = serde_json::Map::new();
                            for (k, v) in entries {
                                block.insert(k.clone(), value_to_config_json(v));
                            }
                            serde_json::Value::Object(block)
                        } else {
                            serde_json::json!({})
                        }
                    })
                    .collect();
                serde_json::Value::Array(blocks)
            }
            _ => value_to_config_json(val),
        },
        Expression::Reference(parts) => {
            serde_json::json!({"references": [parts.join(".")]})
        }
        Expression::Template(parts) => {
            let mut refs = Vec::new();
            for part in parts {
                if let TemplatePart::Interpolation(inner) = part {
                    collect_expr_refs(inner, &mut refs);
                }
            }
            if refs.is_empty() {
                let s: String = parts
                    .iter()
                    .filter_map(|p| match p {
                        TemplatePart::Literal(s) => Some(s.clone()),
                        _ => None,
                    })
                    .collect();
                serde_json::json!({"constant_value": s})
            } else {
                serde_json::json!({"references": refs})
            }
        }
        _ => {
            // For complex expressions, extract any references
            let mut refs = Vec::new();
            collect_expr_refs(expr, &mut refs);
            if refs.is_empty() {
                serde_json::json!({})
            } else {
                serde_json::json!({"references": refs})
            }
        }
    }
}

/// Recursively collect variable/resource references from an expression.
fn collect_expr_refs(expr: &crate::config::types::Expression, refs: &mut Vec<String>) {
    use crate::config::types::{Expression, TemplatePart};
    match expr {
        Expression::Reference(parts) => refs.push(parts.join(".")),
        Expression::Template(parts) => {
            for part in parts {
                if let TemplatePart::Interpolation(inner) = part {
                    collect_expr_refs(inner, refs);
                }
            }
        }
        Expression::FunctionCall { args, .. } => {
            for arg in args {
                collect_expr_refs(arg, refs);
            }
        }
        Expression::GetAttr { object, .. } => collect_expr_refs(object, refs),
        Expression::Index { collection, key } => {
            collect_expr_refs(collection, refs);
            collect_expr_refs(key, refs);
        }
        Expression::Conditional {
            condition,
            true_val,
            false_val,
        } => {
            collect_expr_refs(condition, refs);
            collect_expr_refs(true_val, refs);
            collect_expr_refs(false_val, refs);
        }
        Expression::BinaryOp { left, right, .. } => {
            collect_expr_refs(left, refs);
            collect_expr_refs(right, refs);
        }
        Expression::UnaryOp { operand, .. } => collect_expr_refs(operand, refs),
        Expression::Splat { source, each } => {
            collect_expr_refs(source, refs);
            collect_expr_refs(each, refs);
        }
        Expression::ForExpr {
            collection,
            value_expr,
            key_expr,
            condition,
            ..
        } => {
            collect_expr_refs(collection, refs);
            collect_expr_refs(value_expr, refs);
            if let Some(key) = key_expr {
                collect_expr_refs(key, refs);
            }
            if let Some(cond) = condition {
                collect_expr_refs(cond, refs);
            }
        }
        _ => {}
    }
}

/// Build the full provider config object with all schema attributes.
/// cty msgpack requires ALL attributes to be present (null for unset ones).
fn build_full_provider_config(
    user_config: &serde_json::Value,
    schema: &serde_json::Value,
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
    // Same padding as resources, so nested blocks (assume_role, default_tags) are kept
    Ok(build_full_resource_config(user_config, provider_schema))
}

/// Build a full resource config with all schema attributes.
/// Similar to `build_full_provider_config`, but for resource types.
/// cty msgpack requires ALL attributes to be present (null for unset/computed).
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
    // Add all attributes from schema, handling cty type coercion
    if let Some(attrs) = block.get("attributes").and_then(|a| a.as_array()) {
        for attr in attrs {
            if let Some(name) = attr.get("name").and_then(|n| n.as_str()) {
                let mut value = user_config
                    .get(name)
                    .cloned()
                    .unwrap_or(serde_json::Value::Null);

                // If the cty type is list/set of objects and user provided a single object, wrap it
                if let Some(cty_type) = attr.get("type") {
                    value = coerce_value_to_cty_type(value, cty_type);
                }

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

/// Coerce a JSON value to match the expected cty type.
/// cty types are JSON-encoded, e.g.:
///   "string", "number", "bool"
///   ["list", "string"]
///   ["set", ["object", {"attr1": "string", "attr2": "number"}]]
///   ["object", {"attr1": "string"}]
///   ["map", "string"]
pub fn coerce_value_to_cty_type(
    value: serde_json::Value,
    cty_type: &serde_json::Value,
) -> serde_json::Value {
    if value.is_null() {
        return value;
    }

    match cty_type {
        // Collection types: ["list", elem], ["set", elem], ["map", elem], ["object", attrs]
        serde_json::Value::Array(arr) if arr.len() == 2 => {
            let type_name = arr[0].as_str().unwrap_or("");
            let elem_type = &arr[1];
            match type_name {
                "list" | "set" => match value {
                    // Single object → coerce and wrap in array
                    serde_json::Value::Object(_) => {
                        let coerced = coerce_value_to_cty_type(value, elem_type);
                        serde_json::Value::Array(vec![coerced])
                    }
                    // Already an array → coerce each element recursively
                    serde_json::Value::Array(items) => {
                        let coerced: Vec<serde_json::Value> = items
                            .into_iter()
                            .map(|item| coerce_value_to_cty_type(item, elem_type))
                            .collect();
                        serde_json::Value::Array(coerced)
                    }
                    _ => coerce_value_to_cty_type(value, elem_type),
                },
                "map" => {
                    if let serde_json::Value::Object(map) = value {
                        let coerced: serde_json::Map<String, serde_json::Value> = map
                            .into_iter()
                            .map(|(k, v)| (k, coerce_value_to_cty_type(v, elem_type)))
                            .collect();
                        serde_json::Value::Object(coerced)
                    } else {
                        value
                    }
                }
                "object" => {
                    // elem_type is the attribute map: {"attr1": "string", ...}
                    if let Some(attr_map) = elem_type.as_object() {
                        if let serde_json::Value::Object(mut obj) = value {
                            for (attr_name, attr_type) in attr_map {
                                if let Some(existing) = obj.remove(attr_name) {
                                    obj.insert(
                                        attr_name.clone(),
                                        coerce_value_to_cty_type(existing, attr_type),
                                    );
                                } else {
                                    obj.insert(attr_name.clone(), serde_json::Value::Null);
                                }
                            }
                            serde_json::Value::Object(obj)
                        } else {
                            value
                        }
                    } else {
                        value
                    }
                }
                _ => value,
            }
        }
        // Scalar types: "string", "number", "bool"
        serde_json::Value::String(expected) => match expected.as_str() {
            "string" => match &value {
                serde_json::Value::Number(n) => serde_json::Value::String(n.to_string()),
                serde_json::Value::Bool(b) => serde_json::Value::String(b.to_string()),
                _ => value,
            },
            "number" => match &value {
                serde_json::Value::String(s) => {
                    if let Ok(n) = s.parse::<i64>() {
                        serde_json::Value::Number(n.into())
                    } else if let Ok(n) = s.parse::<f64>() {
                        serde_json::Number::from_f64(n)
                            .map(serde_json::Value::Number)
                            .unwrap_or(value)
                    } else {
                        value
                    }
                }
                serde_json::Value::Bool(b) => {
                    serde_json::Value::Number(if *b { 1 } else { 0 }.into())
                }
                _ => value,
            },
            "bool" => match &value {
                serde_json::Value::String(s) => match s.as_str() {
                    "true" | "1" => serde_json::Value::Bool(true),
                    "false" | "0" => serde_json::Value::Bool(false),
                    _ => value,
                },
                serde_json::Value::Number(n) => {
                    serde_json::Value::Bool(n.as_f64().is_some_and(|v| v != 0.0))
                }
                _ => value,
            },
            _ => value, // Unknown scalar type (e.g., "dynamic")
        },
        _ => value,
    }
}

/// Populate a JSON object with all attributes from a cty object type definition,
/// coercing existing attribute values to match their declared types.
/// cty object type is ["object", {"attr1": "string", "attr2": "number", ...}]
/// The second element is a map of attribute names to their types.
pub fn populate_object_from_cty(
    value: serde_json::Value,
    cty_elem_type: &serde_json::Value,
) -> serde_json::Value {
    // If the element type is ["object", {attr_map}], populate missing attrs as null
    // and coerce existing attribute values to their declared types
    if let serde_json::Value::Array(arr) = cty_elem_type {
        if arr.len() == 2 && arr[0].as_str() == Some("object") {
            if let Some(attr_map) = arr[1].as_object() {
                if let serde_json::Value::Object(mut obj) = value {
                    for (attr_name, attr_type) in attr_map {
                        if let Some(existing) = obj.remove(attr_name) {
                            obj.insert(
                                attr_name.clone(),
                                coerce_value_to_cty_type(existing, attr_type),
                            );
                        } else {
                            obj.insert(attr_name.clone(), serde_json::Value::Null);
                        }
                    }
                    return serde_json::Value::Object(obj);
                }
            }
        }
    }
    value
}

/// Collect a node and all its transitive dependencies (upstream ancestors) into a set.
/// In the DAG, edges go from dependency → dependent, so we walk incoming edges.
fn collect_dependencies(
    graph: &petgraph::graph::DiGraph<DagNode, crate::dag::resource_graph::DependencyEdge>,
    start: petgraph::graph::NodeIndex,
    included: &mut std::collections::HashSet<petgraph::graph::NodeIndex>,
) {
    if !included.insert(start) {
        return; // Already visited
    }
    // Walk incoming edges to find dependencies
    for neighbor in graph.neighbors_directed(start, petgraph::Direction::Incoming) {
        collect_dependencies(graph, neighbor, included);
    }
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

/// Replace ignored top-level attributes in the proposed config with prior state values
/// (`lifecycle.ignore_changes`, Terraform semantics; `all` ignores every attribute).
pub fn apply_ignore_changes(
    config: &serde_json::Value,
    prior: &serde_json::Value,
    ignore: &[String],
) -> serde_json::Value {
    let (Some(cfg), Some(prior)) = (config.as_object(), prior.as_object()) else {
        return config.clone();
    };
    let mut out = cfg.clone();
    for (key, value) in out.iter_mut() {
        if ignore.iter().any(|i| i == "all" || i == key) {
            if let Some(p) = prior.get(key) {
                *value = p.clone();
            }
        }
    }
    serde_json::Value::Object(out)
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
    if lifecycle.prevent_destroy {
        anyhow::bail!(
            "{}: lifecycle.prevent_destroy is set, but this plan would have it {}. \
             Remove prevent_destroy or change the configuration so it is not {}.",
            address,
            verb,
            verb
        );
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

/// Create a new object (plan null -> config, then apply).
async fn create_instance(
    pm: &ProviderManager,
    provider_source: &str,
    resource_type: &str,
    config_json: &serde_json::Value,
) -> Result<crate::provider::protocol::ApplyResult> {
    let create_plan = pm
        .plan_resource(
            provider_source,
            resource_type,
            None,
            Some(config_json),
            config_json,
        )
        .await?;
    pm.apply_resource(
        provider_source,
        resource_type,
        None,
        create_plan.planned_state.as_ref(),
        config_json,
        &create_plan.planned_private,
    )
    .await
}

/// Destroy an existing object (plan prior -> null, then apply).
async fn destroy_instance(
    pm: &ProviderManager,
    provider_source: &str,
    resource_type: &str,
    prior: &serde_json::Value,
    config_json: &serde_json::Value,
) -> Result<()> {
    let destroy_plan = pm
        .plan_resource(
            provider_source,
            resource_type,
            Some(prior),
            None,
            config_json,
        )
        .await?;
    pm.apply_resource(
        provider_source,
        resource_type,
        Some(prior),
        None,
        config_json,
        &destroy_plan.planned_private,
    )
    .await?;
    Ok(())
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
            if prior == planned {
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
