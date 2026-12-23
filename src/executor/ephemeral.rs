//! The ephemeral resource instances a run has open (design 0008, 3.6): opened when a plan or
//! apply walk reaches their node (or before a provider whose configuration reads them is
//! configured), renewed at the provider's `renew_at`, and closed when the walk ends, on
//! success, error and interrupt alike. Their results are marked ephemeral, so the sink
//! checks of design 0007 keep them out of state, plan files and outputs, and their computed
//! strings join the byte scan.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime};

use anyhow::{Context, Result};
use colored::Colorize;
use dashmap::DashMap;

use crate::config::types::{ResourceConfig, WorkspaceConfig};
use crate::cty::{Marks, Type, Value};
use crate::dag::resource_graph::{self, DagNode};
use crate::provider::manager::ProviderManager;

use super::eval::EvalContext;

/// Every open ephemeral instance of the engine's run.
#[derive(Default)]
pub struct EphemeralHandles {
    open: Mutex<Vec<Handle>>,
    /// The results of the open instances, by address.
    values: DashMap<String, Value>,
    /// See [`EphemeralHandles::set_planned`].
    planned: std::sync::atomic::AtomicBool,
}

/// How long a close may take, as OpenTofu waits.
const CLOSE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

struct Handle {
    address: String,
    source: String,
    type_name: String,
    private: Arc<Mutex<Option<Vec<u8>>>>,
    renew: Option<tokio::task::JoinHandle<()>>,
    /// Held while a renew is in flight.
    renewing: Arc<tokio::sync::Mutex<()>>,
    /// Why a renew failed, reported when the handle closes.
    renew_failed: Arc<Mutex<Option<String>>>,
    /// Read by a provider's configuration: open until the providers stop.
    held: bool,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

impl EphemeralHandles {
    /// The ephemeral instance `node` opened (`at_apply`: during apply), its result in `states`
    /// for what reads it. A configuration not known yet during plan gives an unknown result,
    /// opened at apply, as OpenTofu defers it.
    pub async fn open_node(
        &self,
        pm: &Arc<ProviderManager>,
        node: &DagNode,
        ctx: EvalContext,
        states: &DashMap<String, Value>,
        at_apply: bool,
    ) -> Result<()> {
        let DagNode::Ephemeral {
            address,
            resource_type,
            provider_source,
            config,
            ..
        } = node
        else {
            return Ok(());
        };
        let opened = self
            .open(
                pm,
                (address, provider_source, resource_type),
                config,
                &ctx,
                at_apply,
                false,
            )
            .await?;
        states.insert(address.clone(), opened.clone());
        if opened.is_wholly_known() {
            let kind = format!("{address}: Resource postcondition failed");
            let lc = &config.lifecycle;
            super::eval::check_conditions(
                &lc.postconditions,
                &ctx.with_self(opened),
                &kind,
                at_apply,
            )?;
        }
        Ok(())
    }

    /// Open the instance `address` of `config` with the provider instance `source`, or give
    /// the result of the one open already.
    async fn open(
        &self,
        pm: &Arc<ProviderManager>,
        (address, source, type_name): (&str, &str, &str),
        config: &ResourceConfig,
        ctx: &EvalContext,
        at_apply: bool,
        held: bool,
    ) -> Result<Value> {
        if let Some(v) = self.values.get(address) {
            return Ok(v.clone());
        }
        let kind = format!("{address}: Resource precondition failed");
        super::eval::check_conditions(&config.lifecycle.preconditions, ctx, &kind, at_apply)?;
        let invalid = || format!("{address}: invalid configuration");
        let configured =
            super::eval::attributes_to_value(&config.attributes, ctx).with_context(invalid)?;
        super::eval::note_marked(&configured);
        let user_config = super::eval::to_json(&configured).with_context(invalid)?;
        let schema = pm
            .get_ephemeral_schema(source, type_name)
            .await?
            .with_context(|| {
                format!(
                    "{address}: Invalid ephemeral resource type: The provider {} does not support \
                 ephemeral resource \"{type_name}\".",
                    crate::provider::manager::split_instance(source).0
                )
            })?;
        super::engine::check_config_against_schema(
            address,
            &user_config,
            &config.block_paths,
            &schema,
        )?;
        let block = schema.get("block").filter(|b| !b.is_null());
        let ty = block.map_or(Ok(Type::Dynamic), Type::implied_by_block)?;
        if super::unknown::contains_unknown(&user_config) {
            anyhow::ensure!(
                !at_apply,
                "{address}: the configuration is not known during apply (a provider bug?)"
            );
            return Ok(Value::unknown(ty).mark(Marks::EPHEMERAL));
        }
        let config_json = super::engine::decode_config(
            &user_config,
            &schema,
            super::engine::written_blocks(config),
        )
        .with_context(invalid)?;

        println!("{address}: {}", "Opening...".cyan());
        let start = Instant::now();
        let mut opened = (pm.open_ephemeral(source, type_name, &config_json).await)
            .with_context(|| format!("{address}: opening the ephemeral resource failed"))?;
        if super::test_fault("ephemeral-renew", address) {
            opened.renew_at = Some(SystemTime::now());
        }
        println!(
            "{address}: {} after {}s",
            "Open complete".green(),
            start.elapsed().as_secs()
        );
        let marks = super::engine::schema_sensitive_keys(&schema);
        let typed =
            super::eval::typed_state(&opened.result, Some(&ty), marks.iter().map(String::as_str))
                .mark(Marks::EPHEMERAL);
        // Marks keep every part out of state, plans and outputs (as OpenTofu relies on). The
        // secrets among them (sensitive or write-only attributes the provider made, not what
        // the configuration gave it) are also masked in logs and scanned for as a backstop:
        // an id, a name or an ARN is not, as such a string may well be in some state too.
        let mut secret = Vec::new();
        if let Value::Object(attrs) = typed.unmarked() {
            for name in marks.iter().chain(&write_only_names(block)) {
                if let Some(v) = attrs.get(name) {
                    super::eval::value_string_leaves(v, &mut secret);
                }
            }
        }
        let mut given = Vec::new();
        super::eval::value_string_leaves(&configured, &mut given);
        secret.retain(|s| !given.contains(s));
        super::eval::note_run_ephemerals(&secret);
        super::journal::scan_also(&secret);

        let private = Arc::new(Mutex::new(opened.private));
        let renew_failed = Arc::new(Mutex::new(None));
        let renewing = Arc::new(tokio::sync::Mutex::new(()));
        let renew = opened.renew_at.map(|at| {
            let (pm, private, failed, renewing) = (
                Arc::clone(pm),
                Arc::clone(&private),
                Arc::clone(&renew_failed),
                Arc::clone(&renewing),
            );
            let (address, source, type_name) = (
                address.to_string(),
                source.to_string(),
                type_name.to_string(),
            );
            tokio::spawn(async move {
                let mut at = at;
                loop {
                    let wait = at.duration_since(SystemTime::now()).unwrap_or_default();
                    tokio::time::sleep(wait).await;
                    // Held for the call: a close waits for a renew in flight.
                    let _renewing = renewing.lock().await;
                    println!("{address}: {}", "Renewing...".cyan());
                    let current = lock(&private).clone();
                    match pm.renew_ephemeral(&source, &type_name, current).await {
                        Ok((next, new_private)) => {
                            println!("{address}: {}", "Renew complete".green());
                            *lock(&private) = new_private;
                            match next {
                                Some(next) => at = next,
                                None => return,
                            }
                        }
                        Err(e) => {
                            *lock(&failed) = Some(format!(
                                "{address}: renewing the ephemeral resource failed: {e:#}"
                            ));
                            return;
                        }
                    }
                }
            })
        });
        lock(&self.open).push(Handle {
            address: address.to_string(),
            source: source.to_string(),
            type_name: type_name.to_string(),
            private,
            renew,
            renewing,
            renew_failed,
            held,
        });
        self.values.insert(address.to_string(), typed.clone());
        Ok(typed)
    }

    /// Close what the plan or apply walk opened (what a provider's configuration read stays
    /// open). The first failure (of a renew or a close), with the instance's address.
    pub async fn close_walk(&self, pm: &ProviderManager) -> Option<(String, anyhow::Error)> {
        self.close(pm, false).await.into_iter().next()
    }

    /// Close everything still open, before the providers stop.
    pub async fn close_all(&self, pm: &ProviderManager) -> Result<()> {
        match self.close(pm, true).await.into_iter().next() {
            Some((_, e)) => Err(e),
            None => Ok(()),
        }
    }

    /// Whether anything is open (what [`Self::close_all`] would close).
    pub fn any_open(&self) -> bool {
        !lock(&self.open).is_empty()
    }

    /// Mark that a plan opened what provider configurations read: an apply in this process
    /// opens it again (see [`Self::take_planned`]).
    pub fn set_planned(&self) {
        self.planned
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether a plan opened instances since the last call.
    pub fn take_planned(&self) -> bool {
        self.planned
            .swap(false, std::sync::atomic::Ordering::SeqCst)
    }

    /// Close the instances (all, or those not `held`) in parallel, each within OpenTofu's 10
    /// seconds, after any renew in flight. A handle leaves the list only once its close is
    /// done, so a close cut short (a dropped future) leaves it for the next one.
    async fn close(&self, pm: &ProviderManager, all: bool) -> Vec<(String, anyhow::Error)> {
        type Closing = (
            String,
            String,
            String,
            Arc<Mutex<Option<Vec<u8>>>>,
            Option<tokio::task::JoinHandle<()>>,
            Arc<tokio::sync::Mutex<()>>,
            Arc<Mutex<Option<String>>>,
        );
        let closing: Vec<Closing> = (lock(&self.open).iter_mut())
            .filter(|h| all || !h.held)
            .map(|h| {
                (
                    h.address.clone(),
                    h.source.clone(),
                    h.type_name.clone(),
                    Arc::clone(&h.private),
                    h.renew.take(),
                    Arc::clone(&h.renewing),
                    Arc::clone(&h.renew_failed),
                )
            })
            .collect();
        let close_one =
            |(address, source, type_name, private, renew, renewing, failed): Closing| async move {
                if let Some(task) = renew {
                    // Debug builds: the renew the fault asked for is waited for.
                    if super::test_fault("ephemeral-renew", &address) {
                        let _ = tokio::time::timeout(CLOSE_TIMEOUT, task).await;
                    } else {
                        let _in_flight = renewing.lock().await;
                        task.abort();
                    }
                }
                println!("{address}: {}", "Closing...".cyan());
                let start = Instant::now();
                let private = lock(&private).clone();
                let closed = tokio::time::timeout(
                    CLOSE_TIMEOUT,
                    pm.close_ephemeral(&source, &type_name, private),
                )
                .await
                .unwrap_or_else(|_| Err(anyhow::anyhow!("the provider did not answer in time")));
                let error = match closed {
                    Ok(()) => {
                        let after = start.elapsed().as_secs();
                        println!("{address}: {} after {after}s", "Close complete".green());
                        lock(&failed).take().map(|f| anyhow::anyhow!(f))
                    }
                    Err(e) => {
                        Some(e.context(format!("{address}: closing the ephemeral resource failed")))
                    }
                };
                (address, error)
            };
        let done = futures::future::join_all(closing.into_iter().map(close_one)).await;
        let closed: HashSet<&str> = done.iter().map(|(a, _)| a.as_str()).collect();
        lock(&self.open).retain(|h| !closed.contains(h.address.as_str()));
        for a in &closed {
            self.values.remove(*a);
        }
        let mut errors = Vec::new();
        for (address, e) in done {
            if let Some(e) = e {
                tracing::warn!("{e:#}");
                errors.push((address, e));
            }
        }
        errors
    }

    /// Close everything still open now, from synchronous code (a `Drop`): on a multi-threaded
    /// runtime only, which every command runs on.
    pub fn close_all_blocking(&self, pm: &ProviderManager) {
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if !self.any_open() || rt.runtime_flavor() != tokio::runtime::RuntimeFlavor::MultiThread {
            return;
        }
        let _ = tokio::task::block_in_place(|| rt.block_on(self.close_all(pm)));
    }

    /// Open the root module's ephemeral instances the configurations of `providers` read (and
    /// the ephemeral resources those read in turn, first), held open until the providers stop.
    /// Their results, by address, for the providers' configurations to read. `ctx`: the
    /// providers' context (variables, no states).
    pub async fn open_for_providers(
        &self,
        pm: &Arc<ProviderManager>,
        workspace: &WorkspaceConfig,
        providers: &[&crate::config::types::ProviderConfig],
        ctx: &EvalContext,
    ) -> Result<Arc<DashMap<String, Value>>> {
        let states: Arc<DashMap<String, Value>> = Arc::default();
        let mut ordered: Vec<&ResourceConfig> = Vec::new();
        let reads = (providers.iter()).flat_map(|p| p.config.values());
        let mut visiting = HashSet::new();
        for base in resource_graph::ephemeral_references(workspace, reads) {
            order(workspace, &base, &mut visiting, &mut ordered);
        }
        let mut ctx = ctx.clone();
        ctx.resource_states = Arc::clone(&states);
        // Fresh caches: locals read before anything was open would be cached unknown.
        let env = (*ctx.fn_env).clone();
        let ctx = ctx.with_fn_env(env);
        let provider_map = super::engine::build_provider_map(workspace);
        for e in ordered {
            let base = format!("ephemeral.{}.{}", e.resource_type, e.name);
            let source = resource_graph::resolve_provider_source(e, &provider_map);
            let exprs = [
                e.count.as_ref(),
                e.for_each.as_ref(),
                e.lifecycle.enabled.as_ref(),
            ];
            let keys = resource_graph::instance_keys(&base, exprs, &ctx, true)?
                .map_err(|why| anyhow::anyhow!("{why}"))?;
            for key in keys {
                let address = match &key {
                    Some(k) => format!("{base}{}", resource_graph::key_text(k)),
                    None => base.clone(),
                };
                let at = (ctx.clone()).with_node_instance(e, "ephemeral.", key.as_ref());
                // `provider = aws.by[each.key]`: the instance this one selects.
                let own_key = (e.provider_ref.as_deref())
                    .and_then(|p| resource_graph::split_provider_key(p).1);
                let source = match own_key {
                    Some(k) => resource_graph::keyed_instance(&source, k, &at)
                        .with_context(|| address.clone())?,
                    None => source.clone(),
                };
                let ids = (address.as_str(), source.as_str(), e.resource_type.as_str());
                let v = self.open(pm, ids, e, &at, false, true).await?;
                anyhow::ensure!(
                    v.is_wholly_known(),
                    "{address}: a provider's configuration reads it, so oxid opens it before any \
                     resource is planned, but its configuration is not known then (it reads a \
                     managed resource or a data source); give it values known before planning"
                );
                states.insert(address, v);
            }
        }
        Ok(states)
    }
}

/// `base` (`ephemeral.t.n`) after the ephemeral resources its configuration reads.
fn order<'w>(
    ws: &'w WorkspaceConfig,
    base: &str,
    visiting: &mut HashSet<String>,
    out: &mut Vec<&'w ResourceConfig>,
) {
    if !visiting.insert(base.to_string()) {
        return;
    }
    let Some(e) = (ws.ephemerals.iter()).find(|e| {
        base.strip_prefix("ephemeral.") == Some(&format!("{}.{}", e.resource_type, e.name))
    }) else {
        return;
    };
    let lc = &e.lifecycle;
    let reads = (e.attributes.values())
        .chain(e.count.iter())
        .chain(e.for_each.iter())
        .chain(lc.enabled.iter())
        .chain(lc.preconditions.iter().map(|c| &c.condition));
    for dep in resource_graph::ephemeral_references(ws, reads) {
        order(ws, &dep, visiting, out);
    }
    out.push(e);
}

/// Whether the configuration of `provider` reads an ephemeral resource (through locals too).
pub fn reads_ephemeral(
    ws: &WorkspaceConfig,
    provider: &crate::config::types::ProviderConfig,
) -> bool {
    !resource_graph::ephemeral_references(ws, provider.config.values()).is_empty()
}

/// The names of the write-only attributes of the schema block `block`.
fn write_only_names(block: Option<&serde_json::Value>) -> Vec<String> {
    let attrs = block
        .and_then(|b| b.get("attributes"))
        .and_then(|a| a.as_array());
    (attrs.into_iter().flatten())
        .filter(|a| a.get("write_only").and_then(|w| w.as_bool()) == Some(true))
        .filter_map(|a| a.get("name").and_then(|n| n.as_str()).map(String::from))
        .collect()
}

/// The provider instances (as resources name them) whose ephemeral resources the configuration
/// of `provider` reads, directly or through other ephemeral resources.
pub fn providers_read(
    ws: &WorkspaceConfig,
    provider: &crate::config::types::ProviderConfig,
) -> Vec<String> {
    let (mut ordered, mut visiting) = (Vec::new(), HashSet::new());
    for base in resource_graph::ephemeral_references(ws, provider.config.values()) {
        order(ws, &base, &mut visiting, &mut ordered);
    }
    let provider_map = super::engine::build_provider_map(ws);
    // shortcut: unkeyed (a `for_each` provider's block), so ordering a provider behind an
    // ephemeral read through a keyed instance can refuse as a cycle; key it per instance if seen.
    (ordered.into_iter())
        .map(|e| resource_graph::resolve_provider_source(e, &provider_map))
        .collect()
}

/// On Ctrl-C or SIGTERM before a run holds its locks (a plan, the apply prompt; a run that
/// holds them stops through its own handling, then closes), close what is open, stop the
/// providers and exit 130, as OpenTofu closes ephemeral resources when interrupted. A second
/// interrupt exits at once.
pub fn close_on_interrupt(handles: Arc<EphemeralHandles>, pm: Arc<ProviderManager>) {
    #[cfg(unix)]
    {
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return;
        };
        use tokio::signal::unix::{signal, SignalKind};
        let (Ok(mut int), Ok(mut term)) = (
            signal(SignalKind::interrupt()),
            signal(SignalKind::terminate()),
        ) else {
            return;
        };
        rt.spawn(async move {
            loop {
                tokio::select! {
                    _ = int.recv() => {}
                    _ = term.recv() => {}
                }
                if crate::stdout::is_run_started() {
                    continue;
                }
                let closing = async {
                    if handles.any_open() {
                        eprintln!("\nInterrupt received: closing the ephemeral resources open.");
                        let _ = handles.close_all(&pm).await;
                    }
                    let _ = pm.stop_all().await;
                };
                tokio::select! {
                    _ = closing => {}
                    _ = int.recv() => {}
                    _ = term.recv() => {}
                }
                // shortcut: telemetry (the binary's) is not flushed on this exit; route it
                // through `telemetry::exit` if interrupted plans must export their spans.
                #[allow(clippy::disallowed_methods)]
                std::process::exit(130);
            }
        });
    }
    #[cfg(not(unix))]
    let _ = (handles, pm);
}
