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
}

struct Handle {
    address: String,
    source: String,
    type_name: String,
    private: Arc<Mutex<Option<Vec<u8>>>>,
    renew: Option<tokio::task::JoinHandle<()>>,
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
        super::eval::note_marked(&typed);
        // What the provider made (not what the configuration gave it) no state may hold.
        let (mut made, mut given) = (Vec::new(), Vec::new());
        super::eval::value_string_leaves(&typed, &mut made);
        super::eval::value_string_leaves(&configured, &mut given);
        let given: HashSet<String> = given.into_iter().collect();
        made.retain(|s| !given.contains(s));
        super::journal::scan_also(&made);

        let private = Arc::new(Mutex::new(opened.private));
        let renew_failed = Arc::new(Mutex::new(None));
        let renew = opened.renew_at.map(|at| {
            let (pm, private, failed) = (
                Arc::clone(pm),
                Arc::clone(&private),
                Arc::clone(&renew_failed),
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
                    println!("{address}: {}", "Renewing...".cyan());
                    let current = lock(&private).clone();
                    match pm.renew_ephemeral(&source, &type_name, current).await {
                        Ok((next, new_private)) => {
                            println!("{address}: {}", "Renew complete".green());
                            if new_private.is_some() {
                                *lock(&private) = new_private;
                            }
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
            renew_failed,
            held,
        });
        self.values.insert(address.to_string(), typed.clone());
        Ok(typed)
    }

    /// Close what the plan or apply walk opened, last opened first (what a provider's
    /// configuration read stays open). The first failure (of a renew or a close) is returned.
    pub async fn close_walk(&self, pm: &ProviderManager) -> Result<()> {
        self.close(pm, false).await
    }

    /// Close everything still open, before the providers stop.
    pub async fn close_all(&self, pm: &ProviderManager) -> Result<()> {
        self.close(pm, true).await
    }

    async fn close(&self, pm: &ProviderManager, all: bool) -> Result<()> {
        let closing: Vec<Handle> = {
            let mut open = lock(&self.open);
            let (closing, kept) = std::mem::take(&mut *open)
                .into_iter()
                .partition(|h| all || !h.held);
            *open = kept;
            closing
        };
        let mut first: Option<anyhow::Error> = None;
        for h in closing.into_iter().rev() {
            self.values.remove(&h.address);
            if let Some(task) = h.renew {
                // Debug builds: the renew the fault asked for is waited for.
                if super::test_fault("ephemeral-renew", &h.address) {
                    let _ = tokio::time::timeout(std::time::Duration::from_secs(10), task).await;
                } else {
                    task.abort();
                }
            }
            let failed = lock(&h.renew_failed).take();
            println!("{}: {}", h.address, "Closing...".cyan());
            let start = Instant::now();
            let private = lock(&h.private).clone();
            let closed = pm.close_ephemeral(&h.source, &h.type_name, private).await;
            let error = match closed {
                Ok(()) => {
                    println!(
                        "{}: {} after {}s",
                        h.address,
                        "Close complete".green(),
                        start.elapsed().as_secs()
                    );
                    failed.map(|f| anyhow::anyhow!(f))
                }
                Err(e) => Some(e.context(format!(
                    "{}: closing the ephemeral resource failed",
                    h.address
                ))),
            };
            if let Some(e) = error {
                tracing::warn!("{e:#}");
                first.get_or_insert(e);
            }
        }
        first.map_or(Ok(()), Err)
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
                let at = ctx.clone().with_node_instance(e, false, key.as_ref());
                let ids = (address.as_str(), source.as_str(), e.resource_type.as_str());
                let v = self.open(pm, ids, e, &at, false, true).await?;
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
