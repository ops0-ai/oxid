use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

use anyhow::Result;
use colored::Colorize;
use dashmap::DashMap;
use petgraph::graph::NodeIndex;
use tokio::sync::{mpsc, Semaphore};
use tracing::{debug, error, Instrument};

use super::resource_graph::{DagNode, ResourceGraph};

/// Status of a node during execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeStatus {
    Pending,
    Running,
    Succeeded,
    Failed(String),
    Skipped(String),
}

/// Result of executing a single node.
#[derive(Debug)]
pub struct NodeResult {
    pub node_index: NodeIndex,
    pub address: String,
    pub status: NodeStatus,
    pub outputs: Option<serde_json::Value>,
}

/// Operation mode for the walker — controls progress messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalkMode {
    Apply,
    Destroy,
    /// No progress lines: the plan executor prints Terraform-style refresh lines itself.
    Plan,
}

/// Message sent back from worker tasks to the walker.
enum WalkerMessage {
    NodeCompleted(NodeResult),
}

/// Callback signature for node execution.
pub type NodeExecutor = Box<
    dyn Fn(
            NodeIndex,
            DagNode,
        ) -> futures::future::BoxFuture<'static, Result<Option<serde_json::Value>>>
        + Send
        + Sync,
>;

/// Info about a running node for the heartbeat timer.
struct RunningNode {
    address: String,
    verb_progress: &'static str, // "Creating", "Destroying", "Reading"
    verb_past: &'static str,     // "Creation", "Destruction", "Read"
}

/// Event-driven DAG walker that executes nodes as their dependencies are satisfied.
pub struct DagWalker {
    max_parallelism: usize,
    /// Walk only these nodes (`-target`); edges from other nodes are ignored.
    only: Option<HashSet<NodeIndex>>,
}

impl DagWalker {
    pub fn new(max_parallelism: usize) -> Self {
        Self {
            // A zero-permit semaphore would never run anything
            max_parallelism: max_parallelism.max(1),
            only: None,
        }
    }

    /// Walk only `nodes`. Each must have its dependencies in the set, or not need them
    /// walked (a dependency outside it counts as done).
    pub fn only(mut self, nodes: HashSet<NodeIndex>) -> Self {
        self.only = Some(nodes);
        self
    }

    /// Walk the DAG, executing nodes via the provided executor function.
    /// If `changed_addresses` is provided, only those resources will show progress output.
    pub async fn walk(
        &self,
        graph: &ResourceGraph,
        executor: Arc<NodeExecutor>,
        mode: WalkMode,
    ) -> Result<Vec<NodeResult>> {
        self.walk_with_filter(graph, executor, mode, None).await
    }

    /// Walk the DAG with an optional filter for progress display.
    pub async fn walk_with_filter(
        &self,
        graph: &ResourceGraph,
        executor: Arc<NodeExecutor>,
        mode: WalkMode,
        changed_addresses: Option<Arc<std::collections::HashMap<String, String>>>,
    ) -> Result<Vec<NodeResult>> {
        let walked = |idx: &NodeIndex| self.only.as_ref().is_none_or(|o| o.contains(idx));
        let node_count = graph.node_indices().filter(walked).count();
        if node_count == 0 {
            return Ok(Vec::new());
        }

        // Progress counts the nodes it shows: resources and data sources (not outputs), and
        // with a filter only those it names, so the first completion reads [1/N].
        let resource_count = graph
            .node_indices()
            .filter(|idx| {
                walked(idx)
                    && !matches!(
                        graph[*idx],
                        DagNode::Output { .. } | DagNode::Barrier { .. } | DagNode::Check { .. }
                    )
            })
            .filter(|idx| {
                (changed_addresses.as_ref()).is_none_or(|c| c.contains_key(graph[*idx].address()))
            })
            .count();

        // Wall clock for the entire operation — shows parallelism in timestamps
        let wall_clock = Arc::new(Instant::now());

        let semaphore = Arc::new(Semaphore::new(self.max_parallelism));
        let statuses: Arc<DashMap<NodeIndex, NodeStatus>> = Arc::new(DashMap::new());
        let (tx, mut rx) = mpsc::channel::<WalkerMessage>(node_count);

        // Track start times and running node info for heartbeat
        let start_times: Arc<DashMap<NodeIndex, Instant>> = Arc::new(DashMap::new());
        let running_info: Arc<DashMap<NodeIndex, RunningNode>> = Arc::new(DashMap::new());
        let all_done = Arc::new(AtomicBool::new(false));

        // Spawn heartbeat timer — prints "Still creating... [10s elapsed]" every 10s
        let heartbeat_running = Arc::clone(&running_info);
        let heartbeat_times = Arc::clone(&start_times);
        let heartbeat_done = Arc::clone(&all_done);
        let heartbeat_handle = tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                if heartbeat_done.load(Ordering::Relaxed) {
                    break;
                }
                // Print elapsed for all currently running nodes
                for entry in heartbeat_running.iter() {
                    let idx = *entry.key();
                    let info = entry.value();
                    if let Some(start) = heartbeat_times.get(&idx) {
                        let elapsed = start.elapsed().as_secs();
                        if elapsed >= 10 {
                            println!(
                                "{}: Still {}... [{} elapsed]",
                                info.address,
                                info.verb_progress.to_lowercase().cyan(),
                                format_duration(elapsed).bold(),
                            );
                        }
                    }
                }
            }
        });

        // Dependencies not yet succeeded per node (one per edge, so parallel edges count
        // each time): a node is ready when its count reaches zero. O(edges) in total.
        let mut in_degree: HashMap<NodeIndex, usize> = HashMap::new();
        let mut dependents: HashMap<NodeIndex, Vec<NodeIndex>> = HashMap::new();

        for idx in graph.node_indices().filter(walked) {
            in_degree.insert(idx, 0);
            dependents.insert(idx, Vec::new());
            statuses.insert(idx, NodeStatus::Pending);
        }

        for edge in graph.edge_indices() {
            if let Some((from, to)) = graph.edge_endpoints(edge) {
                if walked(&from) && walked(&to) {
                    *in_degree.entry(to).or_insert(0) += 1;
                    dependents.entry(from).or_default().push(to);
                }
            }
        }

        // Find initially ready nodes (no dependencies)
        let ready: Vec<NodeIndex> = in_degree
            .iter()
            .filter(|(_, &deg)| deg == 0)
            .map(|(&idx, _)| idx)
            .collect();

        let mut completed_count = 0;
        let mut resource_completed = 0;
        let mut results: Vec<NodeResult> = Vec::new();

        // Spawn initial ready nodes
        for &idx in &ready {
            spawn_node(
                idx,
                graph,
                &executor,
                &semaphore,
                &statuses,
                &tx,
                mode,
                &start_times,
                &running_info,
                &wall_clock,
                &changed_addresses,
            );
        }

        // Process completions until all nodes are done
        while completed_count < node_count {
            let msg = rx.recv().await;
            match msg {
                Some(WalkerMessage::NodeCompleted(result)) => {
                    let node_idx = result.node_index;
                    let succeeded = result.status == NodeStatus::Succeeded;
                    let is_output = matches!(
                        graph[node_idx],
                        DagNode::Output { .. } | DagNode::Barrier { .. } | DagNode::Check { .. }
                    );

                    // Calculate elapsed time for this node
                    let elapsed_secs = start_times
                        .get(&node_idx)
                        .map(|t| t.elapsed().as_secs())
                        .unwrap_or(0);

                    // Remove from running tracking
                    let node_info = running_info.remove(&node_idx);
                    start_times.remove(&node_idx);

                    statuses.insert(node_idx, result.status.clone());
                    completed_count += 1;
                    if !is_output && node_info.is_some() {
                        resource_completed += 1;
                    }

                    // Extract resource ID from outputs if available
                    let resource_id = result
                        .outputs
                        .as_ref()
                        .and_then(|o| o.get("id"))
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string());

                    // User-facing progress (skip outputs and unchanged resources)
                    if !is_output && node_info.is_some() {
                        match &result.status {
                            NodeStatus::Succeeded => {
                                crate::output::json_ui::apply_done(
                                    &result.address,
                                    Ok(result.outputs.as_ref()),
                                );
                                let verb_past = node_info
                                    .as_ref()
                                    .map(|(_, info)| info.verb_past)
                                    .unwrap_or("Operation");
                                let id_suffix = resource_id
                                    .as_deref()
                                    .map(|id| format!(" [id={}]", id))
                                    .unwrap_or_default();
                                println!(
                                    "{}: {} after {} [{}/{}]{}",
                                    result.address,
                                    format!("{} complete", verb_past).green().bold(),
                                    format_duration(elapsed_secs).bold(),
                                    resource_completed,
                                    resource_count,
                                    id_suffix,
                                );
                            }
                            NodeStatus::Failed(err) => {
                                crate::output::json_ui::apply_done(&result.address, Err(err));
                                error!(
                                    event = "resource.apply.failed",
                                    address = %result.address,
                                    error = %err,
                                    elapsed_secs = elapsed_secs,
                                    "Resource operation failed"
                                );
                                println!(
                                    "{}: {} after {} - {}",
                                    result.address.bold(),
                                    "FAILED".red().bold(),
                                    format_duration(elapsed_secs),
                                    err.red(),
                                );
                            }
                            _ => {}
                        }
                    }

                    if !graph[node_idx].is_barrier() {
                        debug!(
                            address = %result.address,
                            status = ?result.status,
                            elapsed_secs = elapsed_secs,
                            progress = format!("{}/{}", completed_count, node_count),
                            "Node completed"
                        );
                    }

                    if succeeded {
                        if let Some(deps) = dependents.get(&node_idx) {
                            for &dependent_idx in deps {
                                // One per edge (parallel ones too): ready at zero, unless an
                                // earlier failure skipped it.
                                let Some(waiting) = in_degree.get_mut(&dependent_idx) else {
                                    continue;
                                };
                                *waiting -= 1;
                                if *waiting == 0
                                    && statuses
                                        .get(&dependent_idx)
                                        .is_some_and(|s| *s == NodeStatus::Pending)
                                {
                                    spawn_node(
                                        dependent_idx,
                                        graph,
                                        &executor,
                                        &semaphore,
                                        &statuses,
                                        &tx,
                                        mode,
                                        &start_times,
                                        &running_info,
                                        &wall_clock,
                                        &changed_addresses,
                                    );
                                }
                            }
                        }
                    } else {
                        let skipped = collect_transitive_dependents(node_idx, &dependents);
                        for &skip_idx in &skipped {
                            // Already skipped by an earlier failure: count it once.
                            if statuses
                                .get(&skip_idx)
                                .is_some_and(|s| *s != NodeStatus::Pending)
                            {
                                continue;
                            }
                            let skip_address = graph[skip_idx].address().to_string();
                            let skip_is_output = matches!(
                                graph[skip_idx],
                                DagNode::Output { .. }
                                    | DagNode::Barrier { .. }
                                    | DagNode::Check { .. }
                            );
                            let reason = match &result.status {
                                NodeStatus::Skipped(why) => why.clone(),
                                _ => format!("Dependency '{}' failed", result.address),
                            };

                            if !skip_is_output && mode != WalkMode::Plan {
                                resource_completed += 1;
                                println!(
                                    "{}: {} — {}",
                                    skip_address.bold(),
                                    "Skipped".yellow(),
                                    reason.dimmed(),
                                );
                            }

                            statuses.insert(skip_idx, NodeStatus::Skipped(reason.clone()));
                            completed_count += 1;

                            // A barrier only orders: no result to report.
                            if !graph[skip_idx].is_barrier() {
                                results.push(NodeResult {
                                    node_index: skip_idx,
                                    address: skip_address,
                                    status: NodeStatus::Skipped(reason),
                                    outputs: None,
                                });
                            }
                        }
                    }

                    if !graph[node_idx].is_barrier() {
                        results.push(result);
                    }
                }
                None => break,
            }
        }

        // Stop the heartbeat timer
        all_done.store(true, Ordering::Relaxed);
        heartbeat_handle.abort();

        Ok(results)
    }
}

/// Spawn execution of a single node.
#[allow(clippy::too_many_arguments)]
fn spawn_node(
    idx: NodeIndex,
    graph: &ResourceGraph,
    executor: &Arc<NodeExecutor>,
    semaphore: &Arc<Semaphore>,
    statuses: &Arc<DashMap<NodeIndex, NodeStatus>>,
    tx: &mpsc::Sender<WalkerMessage>,
    mode: WalkMode,
    start_times: &Arc<DashMap<NodeIndex, Instant>>,
    running_info: &Arc<DashMap<NodeIndex, RunningNode>>,
    _wall_clock: &Arc<Instant>,
    changed_addresses: &Option<Arc<std::collections::HashMap<String, String>>>,
) {
    let node = graph[idx].clone();
    let address = node.address().to_string();
    let is_output = matches!(
        node,
        DagNode::Output { .. } | DagNode::Barrier { .. } | DagNode::Check { .. }
    );
    let is_data = matches!(node, DagNode::DataSource { .. });
    // A fan-out barrier (edges out of other kinds than `Ordering`) stands for direct edges.
    let fan = node.is_barrier()
        && (graph.edges_directed(idx, petgraph::Direction::Outgoing))
            .any(|e| *e.weight() != crate::dag::resource_graph::DependencyEdge::Ordering);
    let executor = Arc::clone(executor);
    let semaphore = Arc::clone(semaphore);
    let statuses = Arc::clone(statuses);
    let tx = tx.clone();

    let start_times = Arc::clone(start_times);
    let running_info = Arc::clone(running_info);

    statuses.insert(idx, NodeStatus::Running);

    // Only show progress for resources that have actual changes
    let show_progress = if let Some(ref changed) = changed_addresses {
        changed.contains_key(&address)
    } else {
        true // No filter = show everything (plan mode, destroy mode)
    };

    // Show progress for resources only (not outputs, not unchanged)
    let progress = if !is_output && show_progress && mode != WalkMode::Plan {
        // Use the planned action to determine the verb
        let action = changed_addresses
            .as_ref()
            .and_then(|m| m.get(&address))
            .map(|s| s.as_str());

        let (verb_progress, verb_past) = match mode {
            WalkMode::Destroy => ("Destroying", "Destruction"),
            WalkMode::Plan => ("Planning", "Plan"),
            WalkMode::Apply if is_data => ("Reading", "Read"),
            WalkMode::Apply => match action {
                Some("~") => ("Updating", "Update"),
                Some("-") => ("Destroying", "Destruction"),
                Some("-/+") => ("Replacing", "Replacement"),
                _ => ("Creating", "Creation"),
            },
        };

        Some(RunningNode {
            address: address.clone(),
            verb_progress,
            verb_past,
        })
    } else {
        None
    };

    // Made here: `tokio::spawn` drops the span context. Its time includes the permit wait.
    let span = node_span(mode, is_output, &address, changed_addresses);
    let task_span = span.clone();
    let task = async move {
        let _permit = semaphore.acquire().await.unwrap();
        start_times.insert(idx, Instant::now());
        // After an interrupt (or lost locks, or a failed state write) nothing new starts;
        // running nodes finish.
        // It only orders: it completes, so what waits for it stops as it would after the
        // instances themselves (unreported, its own dependents skipped).
        let stopped = !fan && crate::state::lock::stop_requested();
        // Once it runs (not while it waits for a permit), as OpenTofu reports the start
        // inside the node: what never started is never shown starting.
        if let Some(info) = progress.filter(|_| !stopped) {
            println!("{}: {}...", address, info.verb_progress.cyan());
            running_info.insert(idx, info);
            crate::output::json_ui::apply_start(&address, is_data);
        }

        // A panicking node fails like an error; otherwise its result never arrives and the
        // walk waits forever.
        let result = if stopped {
            Ok(None)
        } else {
            futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(executor(idx, node)))
                .await
                .unwrap_or_else(|_| Err(anyhow::anyhow!("internal error: panicked")))
        };

        let node_result = match result {
            _ if stopped => NodeResult {
                node_index: idx,
                address,
                status: NodeStatus::Skipped("not started: the run is stopping".into()),
                outputs: None,
            },
            Ok(outputs) => NodeResult {
                node_index: idx,
                address,
                status: NodeStatus::Succeeded,
                outputs,
            },
            // Stopped before its provider call (`provider_apply`): not started, as above.
            Err(e) if e.chain().any(|c| c.is::<crate::state::lock::Interrupted>()) => NodeResult {
                node_index: idx,
                address,
                status: NodeStatus::Skipped("not started: the run is stopping".into()),
                outputs: None,
            },
            Err(e) => NodeResult {
                node_index: idx,
                address,
                // Masked once here: the console, the logs, `-json` and `runs` all show it.
                status: NodeStatus::Failed(crate::executor::eval::mask_run_secrets(&format!(
                    "{:#}",
                    e
                ))),
                outputs: None,
            },
        };

        let status = match node_result.status {
            NodeStatus::Succeeded => "succeeded",
            NodeStatus::Failed(_) => "failed",
            _ => "skipped",
        };
        task_span.record("oxid.status", status);
        if status == "failed" {
            // The code only: error text never leaves the process (design 0006, 6.7).
            task_span.record("otel.status_code", "ERROR");
        }
        drop(task_span);
        node_result
    };
    tokio::spawn(async move {
        // The span closes before the walker hears of the node: once the walk returns, no node
        // span holds its phase or the root open.
        let node_result = task.instrument(span).await;
        let _ = tx.send(WalkerMessage::NodeCompleted(node_result)).await;
    });
}

/// The node's span (design 0006, 7.2): resource and data source instances only.
fn node_span(
    mode: WalkMode,
    is_output: bool,
    address: &str,
    changed_addresses: &Option<Arc<HashMap<String, String>>>,
) -> tracing::Span {
    if is_output {
        return tracing::Span::none();
    }
    if mode == WalkMode::Plan {
        return tracing::info_span!(
            target: "run_span",
            "Plan resource instance changes",
            oxid.resource_instance.address = address,
            oxid.status = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
        );
    }
    let action = changed_addresses
        .as_ref()
        .and_then(|m| m.get(address))
        .and_then(|symbol| match symbol.as_str() {
            "+" => Some("create"),
            "~" => Some("update"),
            "-" => Some("delete"),
            "-/+" => Some("replace"),
            "<=" => Some("read"),
            _ => None,
        });
    tracing::info_span!(
        target: "run_span",
        "Apply resource instance changes",
        oxid.resource_instance.address = address,
        oxid.action = action,
        oxid.status = tracing::field::Empty,
        otel.status_code = tracing::field::Empty,
    )
}

/// Format seconds into a human-readable duration string.
fn format_duration(secs: u64) -> String {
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

/// Collect all transitive dependents of a node (for cascade skip on failure).
fn collect_transitive_dependents(
    start: NodeIndex,
    dependents: &HashMap<NodeIndex, Vec<NodeIndex>>,
) -> Vec<NodeIndex> {
    let mut visited = HashSet::new();
    let mut stack = vec![start];

    while let Some(node) = stack.pop() {
        if let Some(deps) = dependents.get(&node) {
            for &dep in deps {
                if visited.insert(dep) {
                    stack.push(dep);
                }
            }
        }
    }

    visited.into_iter().collect()
}
