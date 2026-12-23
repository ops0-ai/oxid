use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use petgraph::graph::{DiGraph, NodeIndex};

use crate::config::types::{
    CheckBlock, Expression, ModuleRef, ProvisionerWhen, ResourceConfig, ResourceIndex,
    SourceLocation, WorkspaceConfig,
};
use crate::cty::{Type, Value};
use crate::executor::engine::{EvalContext, EvalScope};
use crate::executor::eval::{eval, mask_error};

/// A node in the resource-level dependency graph.
#[derive(Debug, Clone)]
pub enum DagNode {
    Resource {
        /// With the module instance path: `module.a[0].aws_vpc.main`.
        address: String,
        base_address: String,
        /// The module instance path (`""` at the root, `module.a[0].module.b`).
        module: String,
        resource_type: String,
        name: String,
        provider_source: String,
        config: ResourceConfig,
        index: Option<ResourceIndex>,
        /// What it carries that oxid cannot run, refused only by a plan that would run it
        /// (`refuse_unsupported`).
        unsupported: Vec<Unsupported>,
    },
    DataSource {
        address: String,
        base_address: String,
        module: String,
        resource_type: String,
        name: String,
        provider_source: String,
        config: ResourceConfig,
        index: Option<ResourceIndex>,
        /// The `check` block that scopes it (its name), if any.
        scoped_check: Option<String>,
    },
    Output {
        name: String,
        module_path: String,
    },
    /// Every instance of one resource, as OpenTofu's graph has one node for it: the instances
    /// come before it and it comes before each data source that waits for the resource (see
    /// [`data_waits`]), or before each dependent of every instance (a fan-out, see
    /// [`Builder::add_fan`]). Planned and applied as nothing, counted and shown nowhere. `address`
    /// (`(null_resource.r)`, `(module.a[0].null_resource.r)` for the instances of one module
    /// instance) is no resource's.
    Barrier {
        address: String,
        module: String,
    },
    /// A `check` block (`check.name`, `module.a.check.name`): a leaf after everything its
    /// asserts read. Nothing builds one yet.
    Check {
        address: String,
        module: String,
        check: CheckBlock,
    },
    /// An instance of an `ephemeral` block (design 0008, 3.6), in a plan's or apply's graph:
    /// opened when the walk reaches it, closed when the walk ends.
    Ephemeral {
        address: String,
        base_address: String,
        module: String,
        resource_type: String,
        name: String,
        provider_source: String,
        config: ResourceConfig,
        index: Option<ResourceIndex>,
    },
}

/// A construct an instance carries that oxid cannot execute (a `remote-exec` provisioner).
#[derive(Debug, Clone)]
pub struct Unsupported {
    /// What it is, as written: `provisioner "remote-exec"`.
    pub what: String,
    /// When it would run.
    pub when: ProvisionerWhen,
    pub location: Option<SourceLocation>,
}

impl DagNode {
    pub fn address(&self) -> &str {
        match self {
            DagNode::Resource { address, .. } => address,
            DagNode::DataSource { address, .. } | DagNode::Ephemeral { address, .. } => address,
            DagNode::Output { name, .. } => name,
            DagNode::Barrier { address, .. } | DagNode::Check { address, .. } => address,
        }
    }

    pub fn base_address(&self) -> &str {
        match self {
            DagNode::Resource { base_address, .. } => base_address,
            DagNode::DataSource { base_address, .. } | DagNode::Ephemeral { base_address, .. } => {
                base_address
            }
            DagNode::Output { name, .. } => name,
            DagNode::Barrier { address, .. } | DagNode::Check { address, .. } => address,
        }
    }

    pub fn index(&self) -> Option<&ResourceIndex> {
        match self {
            DagNode::Resource { index, .. } => index.as_ref(),
            DagNode::DataSource { index, .. } | DagNode::Ephemeral { index, .. } => index.as_ref(),
            DagNode::Output { .. } | DagNode::Barrier { .. } | DagNode::Check { .. } => None,
        }
    }

    /// The module instance path (`""` at the root).
    pub fn module(&self) -> &str {
        match self {
            DagNode::Resource { module, .. }
            | DagNode::DataSource { module, .. }
            | DagNode::Ephemeral { module, .. } => module,
            DagNode::Output { module_path, .. } => module_path,
            DagNode::Barrier { module, .. } | DagNode::Check { module, .. } => module,
        }
    }

    /// Whether it is a [`DagNode::Barrier`], which nothing plans, applies or shows.
    pub fn is_barrier(&self) -> bool {
        matches!(self, DagNode::Barrier { .. })
    }
}

/// The type of dependency between nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DependencyEdge {
    /// Explicitly declared via `depends_on` on a resource or data source.
    Explicit,
    /// Declared via `depends_on` on a module call (`module.x`, `module.x.o`), a variable or a
    /// local: what it reaches. A data source's read waits for every managed resource before
    /// those, as OpenTofu's resource ancestors (see [`data_waits`]).
    DependsOnAncestors,
    /// Declared via `depends_on` on one instance of a module call (`module.x[0]`,
    /// `module.x["k"].o`): ordering only, as OpenTofu finds no node for it when deciding
    /// whether to defer a data source's read.
    DependsOnInstance,
    /// Ordering only: a data source is planned after every resource whose change would defer
    /// its read ([`data_waits`]), directly or after another data source waiting for the same.
    Ordering,
    /// Inferred from expression references (e.g. `aws_vpc.main.id`).
    Implicit,
    /// Data source dependency (data sources run during planning).
    DataDependency,
    /// Provider dependency (provider must be configured first).
    ProviderDep,
}

/// A resource-level dependency graph.
pub type ResourceGraph = DiGraph<DagNode, DependencyEdge>;

/// What a `count` or `for_each` that waits for data sources or managed resources expands to
/// (design 0002, 4.3; design 0005).
#[derive(Debug, Clone, Copy)]
pub enum Expansion<'a> {
    /// Plan and apply: the data source values read and managed resource values planned so
    /// far, by instance address (typed and marked, as `resource_states` holds them; every
    /// instance of a resource or none). An expansion that reads a resource not among them is
    /// returned in [`BuiltGraph::pending`].
    Data(&'a HashMap<String, Value>),
    /// Every other caller: such an expansion takes the instances the stored rows (their
    /// addresses) hold under its address.
    State(&'a [String]),
}

/// A `count` or `for_each` not known yet because it reads data sources not read yet or
/// managed resources not planned yet.
#[derive(Debug, Clone)]
pub struct PendingExpansion {
    /// The resource, data source or module call: `data.x.y`, `module.a[0].aws_x.y`,
    /// `module.a[0].module.b`.
    pub address: String,
    /// What it waits for: the data source and managed resource instances it reads
    /// (`data.x.y[0]`, `time_sleep.s`), and the
    /// addresses of expansions it reads that are pending too.
    pub waits_for: Vec<String>,
    /// The error to report when it is still unknown once they are read.
    pub error: String,
}

/// The graph of a configuration tree (see [`build_graph`]).
pub struct BuiltGraph {
    pub graph: ResourceGraph,
    /// Node by address.
    pub nodes: HashMap<String, NodeIndex>,
    /// Expansions still waiting for resources (only with [`Expansion::Data`]). Nothing is
    /// expanded below a pending module call, so the graph is incomplete: read the data
    /// sources and build again, and never plan from it (its rows would look like orphans).
    pub pending: Vec<PendingExpansion>,
    /// The resources and data sources that read an expansion still pending: what they read
    /// has no instances yet, so they cannot be planned before it expands (design 0005).
    pub blocked: HashSet<NodeIndex>,
    /// The scope of each module instance expanded, by its address (`""` for the root). An
    /// instance's `each.value` is as known when the graph was built.
    pub scopes: HashMap<String, Arc<EvalScope>>,
    /// The root module's `import` blocks expanded (a plan's graph only, not a destroy's): the
    /// instance address each imports into, a managed resource node of the graph, which comes
    /// after what the block's `id` and `for_each` read.
    pub imports: std::collections::BTreeMap<String, ImportTarget>,
}

impl BuiltGraph {
    /// The graph, or the error of the first expansion still pending.
    fn complete(self) -> Result<(ResourceGraph, HashMap<String, NodeIndex>)> {
        if let Some(p) = self.pending.first() {
            bail!("{}", p.error);
        }
        Ok((self.graph, self.nodes))
    }
}

/// Build a resource-level dependency graph from a WorkspaceConfig.
///
/// This replaces the module-level DAG with individual resource nodes,
/// enabling resource-level parallelism during plan and apply.
/// Resources with `count` or `for_each` are expanded into individual nodes.
pub fn build_resource_dag(
    workspace: &WorkspaceConfig,
    provider_map: &HashMap<String, String>,
    var_values: &HashMap<String, Value>,
) -> Result<(ResourceGraph, HashMap<String, NodeIndex>)> {
    let none = HashMap::new();
    build_graph(
        workspace,
        provider_map,
        var_values,
        Expansion::Data(&none),
        false,
    )?
    .complete()
}

/// [`build_resource_dag`] for a destroy, which a sensitive `for_each` does not block.
pub fn build_destroy_dag(
    workspace: &WorkspaceConfig,
    provider_map: &HashMap<String, String>,
    var_values: &HashMap<String, Value>,
) -> Result<(ResourceGraph, HashMap<String, NodeIndex>)> {
    let none = HashMap::new();
    build_graph(
        workspace,
        provider_map,
        var_values,
        Expansion::Data(&none),
        true,
    )?
    .complete()
}

/// The graph of a configuration tree (design 0002, 4.3): every resource and data source
/// instance of every module instance, module calls expanded by their `count` / `for_each`
/// (evaluated in the caller), with edges through module inputs and outputs, `depends_on`
/// of resources, outputs and module calls, and each node's provider configuration as the
/// module tree passes and inherits them. `destroy`: a sensitive `for_each` is taken, and every
/// reference to a multi-instance resource links every instance.
pub fn build_graph(
    workspace: &WorkspaceConfig,
    provider_map: &HashMap<String, String>,
    var_values: &HashMap<String, Value>,
    expansion: Expansion<'_>,
    destroy: bool,
) -> Result<BuiltGraph> {
    build_graph_in(
        workspace,
        provider_map,
        var_values,
        expansion,
        destroy,
        None,
    )
}

/// [`build_graph`] with the run's function environment `env` (its phase, plan timestamp and
/// log of the files functions read: a saved plan checks what `count` and `for_each` read).
pub fn build_graph_in(
    workspace: &WorkspaceConfig,
    provider_map: &HashMap<String, String>,
    var_values: &HashMap<String, Value>,
    expansion: Expansion<'_>,
    destroy: bool,
    env: Option<Arc<crate::executor::functions::FnEnv>>,
) -> Result<BuiltGraph> {
    let providers = ModuleProviders::new(workspace, provider_map)?;
    // Splats over resources without instances are known (empty), as in OpenTofu.
    let empty = statically_empty(workspace, var_values);
    let states = dashmap::DashMap::new();
    if let Expansion::Data(values) = expansion {
        for (address, v) in values {
            states.insert(address.clone(), v.clone());
        }
    }
    let expanded: Arc<crate::executor::eval::Expanded> = Arc::default();
    let mut root = EvalScope::from_workspace(workspace).with_empty(&empty);
    root.expanded = Some(expanded.clone());
    root.destroying = destroy;
    root.fn_env = env;
    let ctx =
        EvalContext::with_states(var_values.clone(), Arc::new(states)).with_scope(Arc::new(root));
    let mut b = Builder {
        graph: DiGraph::new(),
        node_map: HashMap::new(),
        base_to_indices: HashMap::new(),
        insts: Vec::new(),
        waiting: Vec::new(),
        waiting_at: HashSet::new(),
        blocked: HashSet::new(),
        provider_map,
        providers,
        expanded,
        expansion,
        destroy,
        memo: RefCell::default(),
        visiting: RefCell::default(),
        data_edges: Vec::new(),
        fan_barriers: HashMap::new(),
        fan_direct: HashMap::new(),
    };
    b.expand(workspace, ctx, None, None)?;
    let pending = b.settle()?;
    // What variables and outputs reach changed while `settle` added nodes.
    b.memo.borrow_mut().clear();
    b.check_data_values()?;
    b.add_edges(workspace)?;
    // An incomplete graph is built again once what it waits for is read.
    let imports = match pending.is_empty() {
        true => b.expand_imports(workspace)?,
        false => Default::default(),
    };

    // Verify no cycles
    if petgraph::algo::is_cyclic_directed(&b.graph) {
        bail!("Circular dependency detected in resource graph");
    }
    propagate_create_before_destroy(&mut b.graph);
    let scopes = b
        .insts
        .iter()
        .map(|i| (i.ctx.scope.module.clone(), i.ctx.scope.clone()))
        .collect();
    Ok(BuiltGraph {
        graph: b.graph,
        nodes: b.node_map,
        pending,
        blocked: b.blocked,
        scopes,
        imports,
    })
}

/// What an `import` block imports into one instance (see [`BuiltGraph::imports`]).
#[derive(Debug, Clone, PartialEq)]
pub struct ImportTarget {
    /// The provider's id of the object; `None` while what it reads is not planned or read yet
    /// (a resource or data source): the plan evaluates it again then, and refuses it if unknown.
    pub id: Option<String>,
    /// `provider = aws.west`, as written.
    pub provider: Option<String>,
    pub location: Option<SourceLocation>,
}

/// One module instance as the builder expanded it.
struct Inst<'w> {
    ws: &'w WorkspaceConfig,
    /// Its context, at module level.
    ctx: EvalContext,
    /// The calling instance and the call (`None` at the root).
    parent: Option<(usize, &'w ModuleRef)>,
    /// Its instance key in the call.
    key: Option<ResourceIndex>,
    /// The instances of each call it makes, as expanded.
    calls: HashMap<&'w str, Vec<(Option<ResourceIndex>, usize)>>,
    /// Its own resource and data source nodes.
    nodes: Vec<NodeIndex>,
}

/// What an expansion not known yet belongs to.
enum Expanding<'w> {
    Resource(&'w ResourceConfig, Mode),
    Call(&'w ModuleRef),
}

/// What kind of object a resource block declares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Managed,
    Data,
    Ephemeral,
}

/// An expansion not known yet: of `what` in the instance `inst`, at `address`.
struct Waiting<'w> {
    inst: usize,
    what: Expanding<'w>,
    address: String,
    error: String,
}

/// What references reach: nodes, and expansions still pending (by address).
#[derive(Default, Clone)]
struct Found {
    nodes: Vec<NodeIndex>,
    pending: Vec<String>,
}

impl Found {
    fn extend(&mut self, other: &Found) {
        self.nodes.extend_from_slice(&other.nodes);
        self.pending.extend_from_slice(&other.pending);
    }
}

/// What [`Builder::add_fan`] gives the instances of one resource once their references
/// resolve to the same everywhere: what they found, as a set, and its direct sources and
/// barriers.
type Steady = (Found, HashSet<NodeIndex>, Vec<DepEdge>, Vec<DepEdge>);

struct Builder<'w> {
    graph: ResourceGraph,
    node_map: HashMap<String, NodeIndex>,
    /// Absolute base address (`module.a[0].aws_x.y`) to its instances' nodes.
    base_to_indices: HashMap<String, Vec<NodeIndex>>,
    insts: Vec<Inst<'w>>,
    waiting: Vec<Waiting<'w>>,
    /// The addresses of `waiting`'s and settled pending expansions.
    waiting_at: HashSet<String>,
    /// See [`BuiltGraph::blocked`].
    blocked: HashSet<NodeIndex>,
    provider_map: &'w HashMap<String, String>,
    providers: ModuleProviders,
    /// The instance keys of every `count` / `for_each` object expanded so far, which every
    /// scope the builder makes reads (see `EvalScope::expanded`).
    expanded: Arc<crate::executor::eval::Expanded>,
    expansion: Expansion<'w>,
    destroy: bool,
    /// What a module variable (`(inst, "var.x")`) or output (`(inst, "output.o")`) reaches.
    memo: RefCell<HashMap<(usize, String), Found>>,
    /// The module variables and outputs being resolved: one reached again is a cycle, which
    /// evaluation reports, so it is cut here.
    visiting: RefCell<HashSet<(usize, String)>>,
    /// Each data source instance's incoming edges that count for its read, as `add_edges`
    /// adds them (for `order_data_waits`, which so walks no edge lists): its `depends_on`
    /// nodes (its own and its calls', shared by its instances) and what its own expressions
    /// reach.
    data_edges: Vec<(NodeIndex, Arc<Vec<DepEdge>>, Vec<NodeIndex>)>,
    /// Each resource's fan-out barrier (see [`Builder::add_fan`]), and the edges its
    /// instances got directly so far, by the resource's first instance.
    fan_barriers: HashMap<NodeIndex, NodeIndex>,
    fan_direct: HashMap<NodeIndex, usize>,
}

/// `address` in the module instance `module`.
fn absolute<'a>(module: &str, address: &'a str) -> Cow<'a, str> {
    match module {
        "" => Cow::Borrowed(address),
        m => Cow::Owned(format!("{m}.{address}")),
    }
}

/// An instance key's text in an address: `[0]`, `["k"]`.
pub fn key_text(key: &ResourceIndex) -> String {
    match key {
        ResourceIndex::Count(i) => format!("[{i}]"),
        ResourceIndex::ForEach(k, _) => format!("[\"{k}\"]"),
    }
}

impl<'w> Builder<'w> {
    /// Expand the module instance of `ws` whose context is `ctx`, and the calls it makes.
    fn expand(
        &mut self,
        ws: &'w WorkspaceConfig,
        ctx: EvalContext,
        parent: Option<(usize, &'w ModuleRef)>,
        key: Option<ResourceIndex>,
    ) -> Result<usize> {
        let id = self.insts.len();
        self.insts.push(Inst {
            ws,
            ctx,
            parent,
            key,
            calls: HashMap::new(),
            nodes: Vec::new(),
        });
        for r in &ws.resources {
            self.expand_resource(id, r, Mode::Managed)?;
        }
        for d in &ws.data_sources {
            self.expand_resource(id, d, Mode::Data)?;
        }
        refuse_scoped_references(ws, &self.insts[id].ctx.scope.module)?;
        super::validation::check_destroy_references(ws, &self.insts[id].ctx.scope.module)?;
        for d in ws.checks.iter().filter_map(|c| c.data.as_ref()) {
            self.expand_resource(id, d, Mode::Data)?;
        }
        // Only a plan's or apply's graph opens ephemeral resources (design 0008, 3.6): a
        // destroy, `validate` and `graph` keep no node of them (a reference reaches what the
        // block's configuration reads).
        if self.ephemeral_nodes() {
            for e in &ws.ephemerals {
                self.expand_resource(id, e, Mode::Ephemeral)?;
            }
        }
        self.note_deprecated_arguments(id);
        for m in &ws.modules {
            self.expand_call(id, m)?;
        }
        Ok(id)
    }

    /// Whether ephemeral resources get nodes: in a plan's or apply's graph.
    fn ephemeral_nodes(&self) -> bool {
        matches!(self.expansion, Expansion::Data(_)) && !self.destroy
    }

    /// OpenTofu's warning for each argument the call that made the instance `id` gives a
    /// variable the module deprecates.
    fn note_deprecated_arguments(&self, id: usize) {
        let inst = &self.insts[id];
        let Some((_, call)) = inst.parent else {
            return;
        };
        let local = call.source.starts_with("./") || call.source.starts_with("../");
        let mut given: Vec<&String> = call.variables.keys().collect();
        given.sort();
        for name in given {
            let decl = inst.ws.variables.iter().find(|v| &v.name == name);
            if let Some(msg) = decl.and_then(|v| v.deprecated.as_ref()) {
                inst.ctx
                    .fn_env
                    .note_deprecation(crate::executor::functions::Deprecation {
                        summary: "Variable marked as deprecated by the module author".into(),
                        detail: format!(
                            "Variable \"{name}\" is marked as deprecated with the following \
                             message:\n{msg}"
                        ),
                        local,
                    });
            }
        }
    }

    fn expand_resource(&mut self, id: usize, r: &'w ResourceConfig, mode: Mode) -> Result<()> {
        let rel = relative_base(r, mode);
        let address = absolute(&self.insts[id].ctx.scope.module, &rel).into_owned();
        let keys = instance_keys(&address, expansion(r), &self.insts[id].ctx, !self.destroy)?;
        match keys {
            Ok(keys) => self.add_nodes(id, r, mode, keys),
            Err(error) => {
                self.wait(id, Expanding::Resource(r, mode), address, error);
                Ok(())
            }
        }
    }

    fn add_nodes(
        &mut self,
        id: usize,
        r: &'w ResourceConfig,
        mode: Mode,
        keys: Vec<Option<ResourceIndex>>,
    ) -> Result<()> {
        let module = self.insts[id].ctx.scope.module.clone();
        let base_address = absolute(&module, &relative_base(r, mode)).into_owned();
        let (mut provider_source, passed) = match module.as_str() {
            "" => (resolve_provider_source(r, self.provider_map), None),
            _ => self
                .providers
                .resolve_keyed(&config_path(&module), r)
                .with_context(|| base_address.clone())?,
        };
        // One instance of a provider `for_each` configuration: passed by a call (keyed in the
        // calling instance's context), or selected by the resource (in each instance's).
        if let Some((call, key)) = passed {
            let ctx = self.call_context(id, &call);
            provider_source = keyed_instance(&provider_source, &key, &ctx)
                .with_context(|| format!("{call}: in `providers`"))?;
        }
        let own_key = (r.provider_ref.as_deref()).and_then(|p| split_provider_key(p).1);
        if r.count.is_some() || r.for_each.is_some() {
            let json = keys.iter().flatten().map(index_json).collect();
            let mut known = self.expanded.lock().unwrap_or_else(|p| p.into_inner());
            known.insert(base_address.clone(), (r.count.is_some(), json));
        }
        for index in keys {
            let address = match &index {
                Some(k) => format!("{base_address}{}", key_text(k)),
                None => base_address.clone(),
            };
            let provider_source = match own_key {
                Some(key) => {
                    let ctx = self.insts[id].ctx.clone().with_index(index.as_ref());
                    keyed_instance(&provider_source, key, &ctx).with_context(|| address.clone())?
                }
                None => provider_source.clone(),
            };
            let (base_address, module) = (base_address.clone(), module.clone());
            let (resource_type, name, config) =
                (r.resource_type.clone(), r.name.clone(), r.clone());
            let node = match mode {
                Mode::Managed => DagNode::Resource {
                    address: address.clone(),
                    base_address,
                    module,
                    resource_type,
                    name,
                    provider_source,
                    config,
                    index,
                    unsupported: unsupported_of(r),
                },
                Mode::Data => DagNode::DataSource {
                    address: address.clone(),
                    base_address,
                    module,
                    resource_type,
                    name,
                    provider_source,
                    config,
                    index,
                    scoped_check: (self.insts[id].ws.checks.iter())
                        .find(|c| c.data.as_ref().is_some_and(|d| std::ptr::eq(d, r)))
                        .map(|c| c.name.clone()),
                },
                Mode::Ephemeral => DagNode::Ephemeral {
                    address: address.clone(),
                    base_address,
                    module,
                    resource_type,
                    name,
                    provider_source,
                    config,
                    index,
                },
            };
            let idx = self.graph.add_node(node);
            insert_node(&mut self.node_map, address, idx)?;
            self.base_to_indices
                .entry(self.graph[idx].base_address().to_string())
                .or_default()
                .push(idx);
            self.insts[id].nodes.push(idx);
        }
        Ok(())
    }

    /// The context the call whose child is the module `call` (no instance keys) evaluates its
    /// arguments in, for the instance `id` or the one of its callers that is of that module:
    /// the caller's, with that instance's `each` or `count`.
    fn call_context(&self, id: usize, call: &str) -> EvalContext {
        let mut at = id;
        while let Some((caller, _)) = self.insts[at].parent {
            if config_path(&self.insts[at].ctx.scope.module) == call {
                return self.insts[caller]
                    .ctx
                    .clone()
                    .with_index(self.insts[at].key.as_ref());
            }
            at = caller;
        }
        self.insts[id].ctx.clone()
    }

    fn expand_call(&mut self, id: usize, m: &'w ModuleRef) -> Result<()> {
        let Some(child) = m.child.as_deref() else {
            // The tree was not loaded (`parse_directory`): nothing to expand.
            return Ok(());
        };
        let address = absolute(
            &self.insts[id].ctx.scope.module,
            &format!("module.{}", m.name),
        )
        .into_owned();
        let keys = instance_keys(
            &address,
            call_expansion(m),
            &self.insts[id].ctx,
            !self.destroy,
        )?;
        match keys {
            Ok(keys) => self.add_instances(id, m, child, keys),
            Err(e) => {
                // OpenTofu's message for a module call (`enabled`'s is the same as elsewhere).
                let error = match m.enabled {
                    Some(_) => e,
                    None => format!("{address}: {UNKNOWN_EXPANSION}"),
                };
                self.wait(id, Expanding::Call(m), address, error);
                Ok(())
            }
        }
    }

    fn add_instances(
        &mut self,
        id: usize,
        m: &'w ModuleRef,
        child: &'w WorkspaceConfig,
        keys: Vec<Option<ResourceIndex>>,
    ) -> Result<()> {
        for key in keys {
            let Some(ctx) = self.insts[id].ctx.module_instance(&m.name, key.as_ref()) else {
                continue;
            };
            let cid = self.expand(child, ctx, Some((id, m)), key.clone())?;
            self.insts[id]
                .calls
                .entry(m.name.as_str())
                .or_default()
                .push((key, cid));
        }
        Ok(())
    }

    fn wait(&mut self, inst: usize, what: Expanding<'w>, address: String, error: String) {
        self.waiting_at.insert(address.clone());
        self.waiting.push(Waiting {
            inst,
            what,
            address,
            error,
        });
    }

    /// Settle the expansions not known: one that reads no resource without a value yet fails;
    /// with [`Expansion::State`] the others expand to the instances state holds; with
    /// [`Expansion::Data`] they are returned.
    fn settle(&mut self) -> Result<Vec<PendingExpansion>> {
        self.retry_with_instances()?;
        let mut pending = Vec::new();
        let mut next = 0;
        while next < self.waiting.len() {
            // What variables and outputs reach changes as `State` adds nodes below.
            self.memo.borrow_mut().clear();
            let (inst, address, error) = {
                let w = &self.waiting[next];
                (w.inst, w.address.clone(), w.error.clone())
            };
            let exprs = match self.waiting[next].what {
                Expanding::Resource(r, _) => expansion(r),
                Expanding::Call(m) => call_expansion(m),
            };
            let (count, enabled) = (exprs[0], exprs[2].is_some());
            let found = self.reached(inst, exprs.into_iter().flatten(), None);
            let mut waits_for: Vec<String> = found
                .nodes
                .iter()
                .filter(|&&i| {
                    matches!(
                        self.graph[i],
                        DagNode::Resource { .. } | DagNode::DataSource { .. }
                    )
                })
                .map(|&i| self.graph[i].address().to_string())
                .filter(|a| match self.expansion {
                    Expansion::Data(known) => !known.contains_key(a),
                    Expansion::State(_) => true,
                })
                .chain(found.pending.into_iter().filter(|p| *p != address))
                .collect();
            waits_for.sort();
            waits_for.dedup();
            if waits_for.is_empty() {
                bail!("{error}");
            }
            match self.expansion {
                Expansion::Data(_) => pending.push(PendingExpansion {
                    address,
                    waits_for,
                    error,
                }),
                Expansion::State(rows) => {
                    let module = self.insts[inst].ctx.scope.module.clone();
                    // `enabled`: the instance without a key, when state holds anything of it.
                    let stored = |prefix: &str| {
                        let held = rows
                            .iter()
                            .any(|r| r == prefix || r.starts_with(&format!("{prefix}.")));
                        held.then_some(None).into_iter().collect::<Vec<_>>()
                    };
                    match self.waiting[next].what {
                        Expanding::Resource(r, mode) => {
                            let keys = match enabled {
                                true => stored(&address),
                                false => stored_keys(rows, &address, None, count.is_some()),
                            };
                            self.add_nodes(inst, r, mode, keys)?;
                        }
                        Expanding::Call(m) => {
                            let keys = match enabled {
                                true => stored(&address),
                                false => stored_keys(rows, &module, Some(&m.name), count.is_some()),
                            };
                            if let Some(child) = m.child.as_deref() {
                                self.add_instances(inst, m, child, keys)?;
                            }
                        }
                    }
                }
            }
            next += 1;
        }
        Ok(pending)
    }

    /// With [`Expansion::Data`], the values of a `count` / `for_each` resource or data source
    /// must be those of every instance it expanded to, or none: a whole one is read from the
    /// instances the values hold, so a partial or stale set would expand what reads it to the
    /// wrong instances (and plan the others' deletion).
    fn check_data_values(&self) -> Result<()> {
        let Expansion::Data(values) = self.expansion else {
            return Ok(());
        };
        let mut given: HashMap<String, HashSet<&str>> = HashMap::new();
        for address in values.keys() {
            if let Ok(a) = crate::config::address::Address::parse(address) {
                if a.key.is_some() {
                    given.entry(a.base()).or_default().insert(address);
                }
            }
        }
        for (base, addresses) in given {
            let expanded: HashSet<&str> = (self.base_to_indices.get(&base).into_iter())
                .flatten()
                .map(|&i| self.graph[i].address())
                .collect();
            if addresses != expanded {
                bail!(
                    "{base}: values were given for some of its instances only, or \
                     for instances it does not have; give every instance's value or none"
                );
            }
        }
        Ok(())
    }

    /// Evaluate the expansions not known again, now that the instances of everything else
    /// are: `for_each = data.x.y` over a data source with `for_each` has the data source's
    /// keys (its values unknown), as OpenTofu expands it. Until nothing more expands.
    fn retry_with_instances(&mut self) -> Result<()> {
        loop {
            let mut progressed = false;
            let mut i = 0;
            while i < self.waiting.len() {
                let (id, address) = (self.waiting[i].inst, self.waiting[i].address.clone());
                let exprs = match self.waiting[i].what {
                    Expanding::Resource(r, _) => expansion(r),
                    Expanding::Call(m) => call_expansion(m),
                };
                // Fresh caches: the values cached before were computed with fewer instances.
                let scope = self.insts[id].ctx.scope.clone();
                let ctx = self.insts[id].ctx.clone().with_scope(scope);
                let Ok(keys) = instance_keys(&address, exprs, &ctx, !self.destroy)? else {
                    i += 1;
                    continue;
                };
                let w = self.waiting.remove(i);
                self.waiting_at.remove(&w.address);
                match w.what {
                    Expanding::Resource(r, mode) => self.add_nodes(id, r, mode, keys)?,
                    Expanding::Call(m) => {
                        if let Some(child) = m.child.as_deref() {
                            self.add_instances(id, m, child, keys)?;
                        }
                    }
                }
                progressed = true;
            }
            if !progressed {
                return Ok(());
            }
        }
    }

    // ─── Edges ──────────────────────────────────────────────────────────────

    fn add_edges(&mut self, workspace: &WorkspaceConfig) -> Result<()> {
        for id in 0..self.insts.len() {
            let ws = self.insts[id].ws;
            let module = self.insts[id].ctx.scope.module.clone();
            // Checked here, as nothing else may read them: the `depends_on` of the calls this
            // instance makes and of its outputs (a child's, read through `module.x.o`).
            for m in &ws.modules {
                let owner = absolute(&module, &format!("module.{}", m.name)).into_owned();
                for dep in &m.depends_on {
                    self.dep_nodes(id, &owner, dep)?;
                }
            }
            for o in ws.outputs.iter().filter(|_| id > 0) {
                let owner = absolute(&module, &format!("output.{}", o.name)).into_owned();
                for dep in &o.depends_on {
                    self.dep_nodes(id, &owner, dep)?;
                }
            }
            let (call_deps, call_refs) = self.call_deps(id)?;
            let implicit_refs: Vec<DepEdge> = (call_refs.iter())
                .map(|&n| (n, DependencyEdge::Implicit))
                .collect();
            let scoped = ws.checks.iter().filter_map(|c| c.data.as_ref());
            for (r, mode) in (ws.resources.iter().map(|r| (r, Mode::Managed)))
                .chain(ws.data_sources.iter().map(|d| (d, Mode::Data)))
                .chain(scoped.map(|d| (d, Mode::Data)))
                .chain(ws.ephemerals.iter().map(|e| (e, Mode::Ephemeral)))
            {
                let is_data = mode == Mode::Data;
                let rel = relative_base(r, mode);
                let base_address = absolute(&module, &rel).into_owned();
                let Some(to_indices) = self.base_to_indices.get(&base_address).cloned() else {
                    continue;
                };
                let mut explicit = call_deps.clone();
                for dep in &r.depends_on {
                    let edge = dep_edge(dep);
                    let nodes = self.dep_nodes(id, &base_address, dep)?;
                    explicit.extend(nodes.into_iter().map(|n| (n, edge)));
                }
                self.add_fan(&explicit, &to_indices, true);
                let explicit = Arc::new(explicit);
                self.add_fan(&implicit_refs, &to_indices, false);

                // Implicit dependencies from expressions (including through locals)
                let mut refs = extract_references_from_attributes(&r.attributes);
                let lc = &r.lifecycle;
                // What conditions and `replace_triggered_by` read is planned first (T6).
                let conditions = (lc.preconditions.iter().chain(&lc.postconditions))
                    .flat_map(|c| [&c.condition, &c.error_message]);
                for expr in (expansion(r).into_iter().flatten())
                    .chain(conditions)
                    .chain(&lc.replace_triggered_by)
                    .chain(provisioner_expressions(r))
                {
                    refs.extend(extract_references_from_expression(expr));
                }
                let mut refs = resolve_through_locals(refs, &ws.locals);
                refs.sort_unstable();
                refs.dedup();
                // References naming no `count.index` or `each.*` resolve the same in every
                // instance: once their fan-outs have barriers, the edges are added from that.
                let same = !(refs.iter()).any(|r| r.contains("count.") || r.contains("each."));
                let mut steady: Option<Steady> = None;
                for &to in &to_indices {
                    if let Some((found, has, direct, barriers)) = &steady {
                        if !has.contains(&to) {
                            if !found.pending.is_empty() {
                                self.blocked.insert(to);
                            }
                            for &(f, e) in direct.iter().chain(barriers) {
                                self.graph.add_edge(f, to, e);
                            }
                            if is_data {
                                let nodes = found.nodes.clone();
                                self.data_edges.push((to, Arc::clone(&explicit), nodes));
                            }
                            continue;
                        }
                    }
                    let at = self.graph[to].index().cloned();
                    let mut found = Found::default();
                    for reference in &refs {
                        // A reference to its own resource links every instance (a cycle, as
                        // for destroy), never one sibling.
                        let own = reference.split('[').next() == Some(rel.as_str());
                        let exact = !self.destroy && !own;
                        self.reference(id, reference, at.as_ref(), exact, &mut found);
                    }
                    if !found.pending.is_empty() {
                        self.blocked.insert(to);
                    }
                    let all = (same && steady.is_none()).then(|| found.nodes.clone());
                    found.nodes.retain(|&from| from != to);
                    let from: Vec<DepEdge> = (found.nodes.iter())
                        .map(|&n| (n, DependencyEdge::Implicit))
                        .collect();
                    let fanned = self.add_fan(&from, &[to], false);
                    if let (Some(nodes), Some((direct, barriers))) = (all, fanned) {
                        if nodes.len() == found.nodes.len() {
                            let has = nodes.iter().copied().collect();
                            let pending = found.pending.clone();
                            steady = Some((Found { nodes, pending }, has, direct, barriers));
                        }
                    }
                    if is_data {
                        self.data_edges
                            .push((to, Arc::clone(&explicit), found.nodes));
                    }
                }
            }
        }
        self.order_data_waits();
        self.add_checks()?;

        // Root outputs
        for output in &workspace.outputs {
            let output_address = format!("output.{}", output.name);
            let to = self.graph.add_node(DagNode::Output {
                name: output.name.clone(),
                module_path: String::new(),
            });
            insert_node(&mut self.node_map, output_address.clone(), to)?;
            for dep in &output.depends_on {
                for from in self.dep_nodes(0, &output_address, dep)? {
                    self.graph.add_edge(from, to, DependencyEdge::Explicit);
                }
            }
            // Preconditions are checked with the value, so what they reference comes first.
            let found = self.reached(0, output_expressions(output), None);
            for from in found.nodes {
                self.graph.add_edge(from, to, DependencyEdge::Implicit);
            }
        }
        Ok(())
    }

    /// The root module's `import` blocks (design 0007, 4.4), each expanded by its `for_each`:
    /// `to` evaluated to an instance address the configuration expands, `id` to a known
    /// string, with OpenTofu's errors; what `id` and `for_each` read comes before the target.
    /// Only a plan's graph (and apply's) has them.
    fn expand_imports(
        &mut self,
        ws: &'w WorkspaceConfig,
    ) -> Result<std::collections::BTreeMap<String, ImportTarget>> {
        let mut out = std::collections::BTreeMap::new();
        if !matches!(self.expansion, Expansion::Data(_)) || self.destroy {
            return Ok(out);
        }
        let mut declared_at: HashMap<String, String> = HashMap::new();
        for block in &ws.imports {
            let ctx = self.insts[0].ctx.clone();
            let keys = match &block.for_each {
                None => vec![None],
                Some(e) => instance_keys("import", [None, Some(e), None], &ctx, true)?
                    .map_err(|e| anyhow::anyhow!("{e}"))?,
            };
            let at = (block.location.as_ref())
                .map(|l| format!("{}:{}", l.file, l.line))
                .unwrap_or_else(|| "an import block".into());
            let reads = std::iter::once(&block.id).chain(&block.for_each);
            let found = self.reached(0, reads, None).nodes;
            let reads_objects = (found.iter()).any(|&n| {
                matches!(
                    self.graph[n],
                    DagNode::Resource { .. } | DagNode::DataSource { .. }
                )
            });

            for key in keys {
                let kctx = ctx.clone().with_index(key.as_ref());
                let address = import_address(&block.to, &kctx)?;
                let target = self.node_map.get(&address).copied();
                let Some(target) =
                    target.filter(|&t| matches!(self.graph[t], DagNode::Resource { .. }))
                else {
                    bail!(
                        "Configuration for import target does not exist: The configuration for \
                         the given import {address} does not exist. All target instances must \
                         have an associated configuration to be imported."
                    );
                };
                if let Some(first) = declared_at.insert(address.clone(), at.clone()) {
                    bail!(
                        "{at}: Duplicate import configuration for \"{address}\": An import block \
                         for the resource \"{address}\" was already declared at {first}. A \
                         resource can have only one import block."
                    );
                }
                let id = eval(&block.id, &kctx)
                    .with_context(|| format!("{at}: in the import block's `id`"))?;
                let id = match id.unmark_deep().0 {
                    v if !v.is_wholly_known() && reads_objects => None,
                    v if !v.is_wholly_known() => bail!(
                        "{at}: Invalid import id argument: The import block \"id\" argument \
                         depends on resource attributes that cannot be determined until apply, \
                         so oxid cannot plan to import this resource."
                    ),
                    v if v.is_null() => {
                        bail!("{at}: Invalid import id argument: The import ID cannot be null.")
                    }
                    v => match crate::cty::convert(&v, &Type::String) {
                        Ok(Value::String(s)) => Some(s.to_string()),
                        _ => bail!(
                            "{at}: Invalid import id argument: The import ID must be a string."
                        ),
                    },
                };
                for &f in found.iter().filter(|&&f| f != target) {
                    self.graph.add_edge(f, target, DependencyEdge::Implicit);
                }
                let import = ImportTarget {
                    id,
                    provider: block.provider.clone(),
                    location: block.location.clone(),
                };
                out.insert(address, import);
            }
        }
        Ok(out)
    }

    /// A [`DagNode::Check`] for each `check` block of each module instance, after its scoped
    /// data source and everything its assertions read.
    fn add_checks(&mut self) -> Result<()> {
        for id in 0..self.insts.len() {
            let ws = self.insts[id].ws;
            let module = self.insts[id].ctx.scope.module.clone();
            for c in &ws.checks {
                let address = absolute(&module, &format!("check.{}", c.name)).into_owned();
                let asserts = c
                    .asserts
                    .iter()
                    .flat_map(|a| [&a.condition, &a.error_message]);
                let mut from = self.reached(id, asserts, None).nodes;
                if let Some(d) = &c.data {
                    let base = absolute(&module, &relative_base(d, Mode::Data)).into_owned();
                    from.extend(
                        self.base_to_indices
                            .get(&base)
                            .into_iter()
                            .flatten()
                            .copied(),
                    );
                }
                from.sort_unstable();
                from.dedup();
                let to = self.graph.add_node(DagNode::Check {
                    address: address.clone(),
                    module: module.clone(),
                    check: c.clone(),
                });
                insert_node(&mut self.node_map, address, to)?;
                for f in from {
                    self.graph.add_edge(f, to, DependencyEdge::Implicit);
                }
            }
        }
        Ok(())
    }

    /// Adds an edge from each of `from` (with its kind) to each of `to`, in that order, but
    /// `from` to itself with `skip_self`. Every instance (more than one) of a resource among
    /// `from`, with one kind, reaches `to` through the resource's [`DagNode::Barrier`] instead
    /// once [`FAN_DIRECT`] edges have come from them directly: `n` dependents of `m`
    /// instances take `n + m` edges, not `n * m`. Its instances have an `Ordering` edge to
    /// it, and it has the kind's edge to each of `to`: what is before what stays the same,
    /// and below that many, so does every edge (see [`edges_in`]). Once each resource that
    /// can fan has its barrier, it returns what each further call with the same `from` (and
    /// `to` of the same resource) adds edges from: the direct sources, then the barriers.
    fn add_fan(
        &mut self,
        from: &[DepEdge],
        to: &[NodeIndex],
        skip_self: bool,
    ) -> Option<(Vec<DepEdge>, Vec<DepEdge>)> {
        let graph = &self.graph;
        // `from` by resource and kind. A resource's instances come in a run, in the order of
        // `base_to_indices`, so the map is rarely used.
        type Key<'k> = (&'k str, DependencyEdge);
        let mut groups: Vec<(Key<'_>, Vec<NodeIndex>)> = Vec::new();
        let mut at: HashMap<Key<'_>, usize> = HashMap::new();
        for &(n, e) in from.iter().filter(|_| from.len() > 1) {
            let key = (graph[n].base_address(), e);
            let i = match groups.last() {
                Some((k, _)) if *k == key => groups.len() - 1,
                _ => *at.entry(key).or_insert_with(|| {
                    groups.push((key, Vec::new()));
                    groups.len() - 1
                }),
            };
            groups[i].1.push(n);
        }
        let mut fanned: Vec<(NodeIndex, DependencyEdge)> = Vec::new();
        let mut counted = false;
        for ((base, e), mut of) in groups {
            let Some(all) = self.base_to_indices.get(base) else {
                continue;
            };
            // Every instance of the resource (more than one), and none of `to`'s: from a
            // resource to itself is no fan-out.
            if all.len() < 2 || of.len() < all.len() {
                continue;
            }
            if of != *all {
                of.sort_unstable();
                of.dedup();
                if of.len() != all.len() {
                    continue;
                }
            }
            if to.iter().any(|&t| graph[t].base_address() == base) {
                continue;
            }
            let first = all[0];
            if !self.fan_barriers.contains_key(&first) {
                let direct = self.fan_direct.entry(first).or_default();
                let more = of.len().saturating_mul(to.len());
                if *direct + more <= FAN_DIRECT {
                    *direct += more;
                    counted = true;
                    continue;
                }
            }
            fanned.push((first, e));
        }
        if fanned.is_empty() {
            for &(f, e) in from {
                for &t in to {
                    if !skip_self || f != t {
                        self.graph.add_edge(f, t, e);
                    }
                }
            }
            return (!counted).then(|| (from.to_vec(), Vec::new()));
        }
        fanned.sort_unstable();
        let skip: HashSet<(&str, DependencyEdge)> = (fanned.iter())
            .map(|&(first, e)| (self.graph[first].base_address(), e))
            .collect();
        let sources: Vec<DepEdge> = (from.iter())
            .filter(|&&(f, e)| !skip.contains(&(self.graph[f].base_address(), e)))
            .copied()
            .collect();
        let direct: Vec<(NodeIndex, NodeIndex, DependencyEdge)> = (sources.iter())
            .flat_map(|&(f, e)| to.iter().map(move |&t| (f, t, e)))
            .filter(|&(f, t, _)| !skip_self || f != t)
            .collect();
        for (f, t, e) in direct {
            self.graph.add_edge(f, t, e);
        }
        let mut barriers = Vec::new();
        for (first, e) in fanned {
            let b = match self.fan_barriers.get(&first) {
                Some(&b) => b,
                None => {
                    let b = self.graph.add_node(DagNode::Barrier {
                        address: format!("({})", self.graph[first].base_address()),
                        module: self.graph[first].module().to_string(),
                    });
                    let base = self.graph[first].base_address();
                    for &n in &self.base_to_indices[base] {
                        self.graph.add_edge(n, b, DependencyEdge::Ordering);
                    }
                    self.fan_barriers.insert(first, b);
                    b
                }
            };
            for &t in to {
                self.graph.add_edge(b, t, e);
            }
            barriers.push((b, e));
        }
        (!counted).then_some((sources, barriers))
    }

    /// The nodes and pending expansions the expressions `exprs` of the instance `id` reach,
    /// for its instance `at`.
    fn reached<'e>(
        &self,
        id: usize,
        exprs: impl Iterator<Item = &'e Expression>,
        at: Option<&ResourceIndex>,
    ) -> Found {
        let refs = exprs.flat_map(extract_references_from_expression).collect();
        let mut refs = resolve_through_locals(refs, &self.insts[id].ws.locals);
        refs.sort_unstable();
        refs.dedup();
        let mut found = Found::default();
        for r in &refs {
            self.reference(id, r, at, !self.destroy, &mut found);
        }
        found
    }

    /// What the reference `r` (as [`collect_references`] gives it, locals expanded) of the
    /// instance `id` reaches, for its instance `at`. With `exact`, an index known before
    /// planning links only the instance it names (see [`resolve_ref_indices`]).
    fn reference(
        &self,
        id: usize,
        r: &str,
        at: Option<&ResourceIndex>,
        exact: bool,
        found: &mut Found,
    ) {
        let inst = &self.insts[id];
        if let Some(name) = r.strip_prefix("var.") {
            // A child's variable: what the call's argument reads in the caller, for this
            // instance's `count.index` / `each`.
            let Some((caller, call)) = inst.parent else {
                return;
            };
            let Some(arg) = call.variables.get(name) else {
                return;
            };
            let key = inst.key.clone();
            self.memoized(id, r, found, || {
                self.reached(caller, std::iter::once(arg), key.as_ref())
            });
            return;
        }
        if let Some(rest) = r
            .strip_prefix("ephemeral.")
            .filter(|_| !self.ephemeral_nodes())
        {
            // No node (see `expand`): what its configuration reads.
            let Some(e) = inst.ws.ephemerals.iter().find(|e| {
                rest.split_once('.') == Some((e.resource_type.as_str(), e.name.as_str()))
            }) else {
                return;
            };
            self.memoized(id, r, found, || {
                let exprs = (e.attributes.values()).chain(expansion(e).into_iter().flatten());
                self.reached(id, exprs, None)
            });
            return;
        }
        if let Some(rest) = r.strip_prefix(MODULE_REF) {
            let mut parts = rest.splitn(3, '\0');
            let (name, index, output) = (
                parts.next().unwrap_or_default(),
                parts.next().unwrap_or_default(),
                parts.next().unwrap_or_default(),
            );
            let Some(instances) = inst.calls.get(name) else {
                let call = format!("module.{name}");
                let call = absolute(&inst.ctx.scope.module, &call).into_owned();
                if self.waiting_at.contains(&call) {
                    found.pending.push(call);
                } else if output.is_empty() {
                    // A call with no instances (`count = 0`): still what it reads.
                    self.close(id, name, found);
                }
                return;
            };
            // Without an output (`module.c`, `length(module.c)`, `module.c[1]`): OpenTofu's
            // `module.c (close)`, every node and output of every instance.
            if output.is_empty() {
                self.close(id, name, found);
                return;
            }
            // `module.c[k].o` reads one instance when `k` is known before planning.
            let key = match index {
                "" => None,
                i => static_key(&i[1..i.len() - 1], at).filter(|_| exact),
            };
            for (k, cid) in instances {
                let selected = match (&key, k) {
                    (None, _) => true,
                    (Some(want), Some(k)) => index_json(k) == *want,
                    (Some(_), None) => true,
                };
                if !selected {
                    continue;
                }
                self.outputs_reach(*cid, Some(output), found);
            }
            return;
        }
        let module = &inst.ctx.scope.module;
        let nodes =
            resolve_ref_indices(module, r, at, exact, &self.node_map, &self.base_to_indices);
        if nodes.is_empty() {
            let base = r.split('[').next().unwrap_or(r);
            let base = absolute(module, base);
            if self.waiting_at.contains(base.as_ref()) {
                found.pending.push(base.into_owned());
            }
        }
        found.nodes.extend(nodes);
    }

    /// What the output `output` (every output with `None`) of the module instance `id`
    /// reaches: its value, preconditions and `depends_on`, and (as every output waits for
    /// OpenTofu's module expansion node) what the calls that made the instance wait for.
    fn outputs_reach(&self, id: usize, output: Option<&str>, found: &mut Found) {
        let ws = self.insts[id].ws;
        for out in ws
            .outputs
            .iter()
            .filter(|o| output.is_none_or(|n| n == o.name))
        {
            let slot = format!("output.{}", out.name);
            self.memoized(id, &slot, found, || {
                let mut f = self.reached(id, output_expressions(out), None);
                for dep in &out.depends_on {
                    // `depends_on` is checked with the instance's other nodes.
                    f.nodes
                        .extend(self.dep_nodes(id, "", dep).unwrap_or_default());
                }
                // Checked when the instance's own edges are added.
                let (explicit, implicit) = self.call_deps(id).unwrap_or_default();
                f.nodes.extend(explicit.into_iter().map(|(n, _)| n));
                f.nodes.extend(implicit);
                f
            });
        }
    }

    /// OpenTofu's close node of the call `name` in the instance `id`: every node and output
    /// under its instances, and what it and every call under it reads with its arguments,
    /// `count`, `for_each` and `depends_on`, which the close node waits for even with no
    /// instances.
    fn close(&self, id: usize, name: &str, found: &mut Found) {
        let mut calls = vec![(id, name)];
        while let Some((caller, name)) = calls.pop() {
            let inst = &self.insts[caller];
            if let Some(call) = inst.ws.modules.iter().find(|m| m.name == name) {
                self.call_reach(caller, call, found);
            }
            for &(_, c) in inst.calls.get(name).into_iter().flatten() {
                found.nodes.extend_from_slice(&self.insts[c].nodes);
                self.outputs_reach(c, None, found);
                let ws = self.insts[c].ws;
                calls.extend(ws.modules.iter().map(|m| (c, m.name.as_str())));
            }
        }
    }

    /// What the call `call` of the instance `id` reads with its arguments, `count`,
    /// `for_each` and `depends_on`, whatever its instances, and what the calls that made `id`
    /// wait for (OpenTofu's expansion node of `call` waits for theirs).
    fn call_reach(&self, id: usize, call: &ModuleRef, found: &mut Found) {
        self.memoized(id, &format!("call.{}", call.name), found, || {
            let exprs = (call.variables.values())
                .chain(&call.count)
                .chain(&call.for_each)
                .chain(&call.enabled);
            let mut f = self.reached(id, exprs, None);
            for dep in &call.depends_on {
                // Checked when the instance's own edges are added.
                f.nodes
                    .extend(self.dep_nodes(id, "", dep).unwrap_or_default());
            }
            let (explicit, implicit) = self.call_deps(id).unwrap_or_default();
            f.nodes.extend(explicit.into_iter().map(|(n, _)| n));
            f.nodes.extend(implicit);
            f
        });
    }

    /// Orders each data source after every managed resource whose change defers its read
    /// ([`data_waits`]). OpenTofu's graph has one node per resource, so every instance of one
    /// comes first (`r[1]` when `r[0]` is named, every `per` instance when `per[each.key]` is).
    /// Where some instance of such a resource is not before the data source already, a
    /// [`DagNode::Barrier`] of the resource (one per resource, or per module instance for a
    /// resource of the data source's own module) has every instance before it and comes
    /// before the data source: a cycle, a `-target` or a skip through it is one OpenTofu's
    /// resource node gives too. Data sources get no edge from one another.
    fn order_data_waits(&mut self) {
        // A resource class, and the module instance for one of the data source's own module.
        type BarrierKey = (usize, Option<String>);
        let records = std::mem::take(&mut self.data_edges);
        let graph = &self.graph;
        let mut index = WaitsIndex::new(graph);
        // The waits by the shared lists, the managed resources the data source's
        // configuration names among its references, and its module instance.
        type ListsKey<'k> = (*const Vec<DepEdge>, Vec<NodeIndex>, &'k str);
        let mut waits_of: HashMap<ListsKey<'_>, Option<Arc<Vec<NodeIndex>>>> = HashMap::new();
        // The waits by barrier, with how many instances each has (by the waits' `Arc`, which
        // `index` keeps alive).
        let mut grouped: HashMap<*const Vec<NodeIndex>, Vec<(BarrierKey, usize)>> = HashMap::new();
        // The data source's direct parents by barrier, by the lists they come from.
        type ParentsKey = (*const Vec<DepEdge>, Vec<NodeIndex>);
        let mut parents_of: HashMap<ParentsKey, HashMap<BarrierKey, usize>> = HashMap::new();
        let mut needed: Vec<(BarrierKey, NodeIndex)> = Vec::new();
        for (d, explicit, refs) in &records {
            let DagNode::DataSource { config, module, .. } = &graph[*d] else {
                continue;
            };
            let names = index.named(*d, config, module);
            let mut named: Vec<NodeIndex> = (refs.iter().copied())
                .filter(|&n| index.managed(n) && names.contains(graph[n].base_address()))
                .collect();
            named.sort_unstable();
            named.dedup();
            // The calls' expansion reads are not counted, so not in the key.
            let waits_key = (Arc::as_ptr(explicit), named, module.as_str());
            let waits = match waits_of.get(&waits_key) {
                Some(w) => w.clone(),
                None => {
                    let sources = (explicit.iter().map(|&(n, e)| (n, e, false))).chain(
                        waits_key
                            .1
                            .iter()
                            .map(|&n| (n, DependencyEdge::Implicit, true)),
                    );
                    let w = index.waits(*d, sources.collect::<Vec<_>>());
                    waits_of.insert(waits_key, w.clone());
                    w
                }
            };
            let Some(waits) = waits.filter(|w| !w.is_empty()) else {
                continue;
            };
            let Some(own) = index.class_path(*d).map(str::to_string) else {
                continue;
            };
            let scope = |n: NodeIndex, c: usize, index: &WaitsIndex<'_>| -> BarrierKey {
                let m = graph[n].module();
                (c, (index.paths[c] == own).then(|| m.to_string()))
            };
            let groups = grouped.entry(Arc::as_ptr(&waits)).or_insert_with(|| {
                let mut counts: HashMap<BarrierKey, usize> = HashMap::new();
                for &w in waits.iter() {
                    if let Some(c) = index.class_of[w.index()] {
                        *counts.entry(scope(w, c, &index)).or_default() += 1;
                    }
                }
                let mut groups: Vec<_> = counts.into_iter().collect();
                groups.sort_unstable();
                groups
            });
            let mut own_refs = refs.clone();
            own_refs.sort_unstable();
            own_refs.dedup();
            let parents = parents_of
                .entry((Arc::as_ptr(explicit), own_refs))
                .or_insert_with_key(|(_, own_refs)| {
                    let mut seen = HashSet::new();
                    let mut counts: HashMap<BarrierKey, usize> = HashMap::new();
                    let nodes = (explicit.iter().map(|&(n, _)| n)).chain(own_refs.iter().copied());
                    for n in nodes.filter(|&n| index.managed(n)) {
                        if let Some(c) = index.class_of[n.index()].filter(|_| seen.insert(n)) {
                            *counts.entry(scope(n, c, &index)).or_default() += 1;
                        }
                    }
                    counts
                });
            for (key, count) in groups.iter() {
                if parents.get(key).copied().unwrap_or(0) < *count {
                    needed.push((key.clone(), *d));
                }
            }
        }
        // Each barrier's instances, before it.
        let mut members: HashMap<BarrierKey, (String, Vec<NodeIndex>)> = HashMap::new();
        for (key, _) in &needed {
            if members.contains_key(key) {
                continue;
            }
            let (c, scope) = key;
            let of: Vec<NodeIndex> = (index.members[*c].iter().copied())
                .filter(|&n| scope.as_ref().is_none_or(|m| graph[n].module() == m))
                .collect();
            let Some(&first) = of.first() else {
                continue;
            };
            let (module, base) = (graph[first].module(), graph[first].base_address());
            let rel = match module {
                "" => base,
                m => &base[m.len() + 1..],
            };
            let address = match (scope, module) {
                (Some(m), _) => absolute(m, rel).into_owned(),
                (None, "") => rel.to_string(),
                (None, m) => format!("{}.{rel}", config_path(m)),
            };
            members.insert(key.clone(), (address, of));
        }
        let mut barriers: HashMap<BarrierKey, NodeIndex> = HashMap::new();
        for (key, (address, of)) in members {
            let module = key.1.clone().unwrap_or_default();
            let b = self.graph.add_node(DagNode::Barrier {
                address: format!("({address})"),
                module,
            });
            for n in of {
                self.graph.add_edge(n, b, DependencyEdge::Ordering);
            }
            barriers.insert(key, b);
        }
        for (key, d) in needed {
            if let Some(&b) = barriers.get(&key) {
                self.graph.add_edge(b, d, DependencyEdge::Ordering);
            }
        }
    }

    /// `found` extended by what `make` gives for `(id, slot)`, computed once.
    fn memoized(&self, id: usize, slot: &str, found: &mut Found, make: impl FnOnce() -> Found) {
        let key = (id, slot.to_string());
        if let Some(f) = self.memo.borrow().get(&key) {
            found.extend(f);
            return;
        }
        if !self.visiting.borrow_mut().insert(key.clone()) {
            return;
        }
        let f = make();
        self.visiting.borrow_mut().remove(&key);
        found.extend(&f);
        self.memo.borrow_mut().insert(key, f);
    }

    /// The nodes the `depends_on` entry `dep` of `owner` (empty: checked already) in the
    /// instance `id` names: a resource or data source (or one instance of it), or a module
    /// call, whose every node it names.
    fn dep_nodes(&self, id: usize, owner: &str, dep: &str) -> Result<Vec<NodeIndex>> {
        let inst = &self.insts[id];
        // `var.x` / `local.x` (as terraform-google-modules write `depends_on =
        // [var.module_depends_on]`): what its value reads, as OpenTofu's graph edge to the
        // variable or local makes it.
        if let Some((kind @ ("var" | "local"), rest)) = dep.split_once('.') {
            let name = &rest[..rest.find(['.', '[']).unwrap_or(rest.len())];
            if name.len() < rest.len() {
                bail!(
                    "{owner}: Invalid depends_on reference: References in depends_on must be \
                     to a whole object (resource, etc), not to an attribute of an object \
                     (`{dep}`)."
                );
            }
            let declared = match kind {
                "var" => inst.ws.variables.iter().any(|v| v.name == name),
                _ => inst.ws.locals.contains_key(name),
            };
            if !owner.is_empty() && !declared {
                bail!(
                    "{owner}: depends_on refers to `{dep}`, which is not declared in the \
                     configuration"
                );
            }
            let mut found = Found::default();
            for r in resolve_through_locals(vec![format!("{kind}.{name}")], &inst.ws.locals) {
                self.reference(id, &r, None, false, &mut found);
            }
            // In a module, OpenTofu's variable and local nodes wait for its expansion node.
            let (explicit, implicit) = self.call_deps(id)?;
            found.nodes.extend(explicit.into_iter().map(|(n, _)| n));
            found.nodes.extend(implicit);
            found.nodes.sort_unstable();
            found.nodes.dedup();
            return Ok(found.nodes);
        }
        if let Some(rest) = dep.strip_prefix("module.") {
            // `module.x`, `module.x[k]` (OpenTofu's module close node: every node and output
            // of the instances) or `module.x.o` / `module.x[k].o` (that output).
            let invalid = || {
                anyhow::anyhow!(
                    "{owner}: depends_on entry `{dep}` must name a module call, an instance of \
                     it with a literal key, or one of its outputs"
                )
            };
            let end = rest.find(['[', '.']).unwrap_or(rest.len());
            let (name, mut rest) = rest.split_at(end);
            let mut key = None;
            if let Some(r) = rest.strip_prefix('[') {
                let close = r.find(']').ok_or_else(invalid)?;
                key = Some(static_key(&r[..close], None).ok_or_else(invalid)?);
                rest = &r[close + 1..];
            }
            let output = match rest {
                "" => None,
                r => Some(
                    r.strip_prefix('.')
                        .filter(|o| is_identifier(o))
                        .ok_or_else(invalid)?,
                ),
            };
            let call = inst.ws.modules.iter().find(|m| m.name == name);
            if !is_identifier(name) {
                return Err(invalid());
            }
            if !owner.is_empty() {
                let Some(call) = call else {
                    bail!(
                        "{owner}: depends_on refers to `{dep}`, which is not declared in the \
                         configuration"
                    );
                };
                let child_has = |o: &str| {
                    call.child
                        .as_deref()
                        .is_none_or(|c| c.outputs.iter().any(|x| x.name == o))
                };
                if let Some(o) = output.filter(|o| !child_has(o)) {
                    bail!("{owner}: depends_on refers to `{dep}`: the module has no output `{o}`");
                }
            }
            let mut found = Found::default();
            let instances = inst.calls.get(name).into_iter().flatten();
            match output {
                // `module.x` and `module.x[k]`: `module.x (close)`, every instance, as
                // OpenTofu reads a module instance in `depends_on`.
                None => self.close(id, name, &mut found),
                Some(o) => {
                    for (k, cid) in instances {
                        let other = key
                            .as_ref()
                            .is_some_and(|want| k.as_ref().map(index_json).as_ref() != Some(want));
                        if !other {
                            self.outputs_reach(*cid, Some(o), &mut found);
                        }
                    }
                }
            }
            found.nodes.sort_unstable();
            found.nodes.dedup();
            return Ok(found.nodes);
        }
        if !owner.is_empty() {
            check_dep(inst.ws, owner, dep)?;
        }
        Ok(resolve_dep_indices(
            &inst.ctx.scope.module,
            dep,
            &self.node_map,
            &self.base_to_indices,
        ))
    }

    /// The nodes every node of the instance `id` waits for through the calls that made it and
    /// its callers: what their `depends_on` names, and (as OpenTofu's module expansion node)
    /// what their `count` / `for_each` read. The `depends_on` nodes come with their edge, as
    /// OpenTofu's `parentModuleDependsOn` takes them: every resource before what an entry
    /// names counts, also for an entry on a resource; an entry on an instance of a call or
    /// of a resource counts nothing.
    fn call_deps(&self, id: usize) -> Result<(Vec<DepEdge>, Vec<NodeIndex>)> {
        let (mut explicit, mut implicit) = (Vec::new(), Vec::new());
        let mut at = id;
        while let Some((caller, call)) = self.insts[at].parent {
            let module = &self.insts[caller].ctx.scope.module;
            let owner = absolute(module, &format!("module.{}", call.name)).into_owned();
            for dep in &call.depends_on {
                // OpenTofu finds no node for an instance (`null_resource.x["a"]`) there.
                let instance = dep.strip_prefix("data.").unwrap_or(dep).contains('[');
                let edge = match dep_edge(dep) {
                    DependencyEdge::Explicit if instance => DependencyEdge::DependsOnInstance,
                    DependencyEdge::Explicit => DependencyEdge::DependsOnAncestors,
                    e => e,
                };
                let nodes = self.dep_nodes(caller, &owner, dep)?;
                explicit.extend(nodes.into_iter().map(|n| (n, edge)));
            }
            let expansion = call_expansion(call).into_iter().flatten();
            implicit.extend(self.reached(caller, expansion, None).nodes);
            at = caller;
        }
        explicit.sort_unstable();
        explicit.dedup();
        implicit.sort_unstable();
        implicit.dedup();
        Ok((explicit, implicit))
    }
}

/// A node a `depends_on` entry names, with the edge it gives it.
pub type DepEdge = (NodeIndex, DependencyEdge);

/// The edge a `depends_on` entry gives what it names: [`DependencyEdge::Explicit`] for a
/// resource or data source (or an instance of one), [`DependencyEdge::DependsOnInstance`]
/// for an instance of a module call or its output, [`DependencyEdge::DependsOnAncestors`]
/// for a module call, its output, a variable or a local.
fn dep_edge(dep: &str) -> DependencyEdge {
    match dep.split_once('.') {
        Some(("module", rest)) => match rest.find(['[', '.']).map(|i| &rest[i..=i]) {
            Some("[") => DependencyEdge::DependsOnInstance,
            _ => DependencyEdge::DependsOnAncestors,
        },
        Some(("var" | "local", _)) => DependencyEdge::DependsOnAncestors,
        _ => DependencyEdge::Explicit,
    }
}

/// The edges into `n` (each source with its kind) as without fan-out barriers (see
/// [`Builder::add_fan`]): one from such a barrier is one from each of its instances. Its
/// edges out are of the kinds they stand for; a data-wait barrier's are all `Ordering`.
pub fn edges_in(graph: &ResourceGraph, n: NodeIndex) -> Vec<DepEdge> {
    use petgraph::visit::EdgeRef;
    let mut out = Vec::new();
    for e in graph.edges_directed(n, petgraph::Direction::Incoming) {
        let (s, kind) = (e.source(), *e.weight());
        match graph[s].is_barrier() && kind != DependencyEdge::Ordering {
            true => out.extend(
                (graph.neighbors_directed(s, petgraph::Direction::Incoming)).map(|m| (m, kind)),
            ),
            false => out.push((s, kind)),
        }
    }
    out
}

/// Whether `n` is a fan-out barrier (see [`Builder::add_fan`]): one with edges out of other
/// kinds than `Ordering`, which stand for an edge from each of its instances.
pub fn is_fan(graph: &ResourceGraph, n: NodeIndex) -> bool {
    graph[n].is_barrier()
        && (graph.edges_directed(n, petgraph::Direction::Outgoing))
            .any(|e| *e.weight() != DependencyEdge::Ordering)
}

/// The edges out of `n` (each target with its kind) as without fan-out barriers: see
/// [`edges_in`].
pub fn edges_out(graph: &ResourceGraph, n: NodeIndex) -> Vec<DepEdge> {
    use petgraph::visit::EdgeRef;
    let mut out = Vec::new();
    for e in graph.edges_directed(n, petgraph::Direction::Outgoing) {
        let t = e.target();
        let before = out.len();
        if graph[t].is_barrier() {
            let fans = (graph.edges_directed(t, petgraph::Direction::Outgoing))
                .filter(|f| *f.weight() != DependencyEdge::Ordering);
            out.extend(fans.map(|f| (f.target(), *f.weight())));
        }
        if out.len() == before {
            out.push((t, *e.weight()));
        }
    }
    out
}

/// The nodes before `from` in `graph`, by any edge.
fn ancestors(
    graph: &ResourceGraph,
    from: impl IntoIterator<Item = NodeIndex>,
) -> HashSet<NodeIndex> {
    let mut stack: Vec<NodeIndex> = from.into_iter().collect();
    let mut seen = HashSet::new();
    while let Some(n) = stack.pop() {
        for p in graph.neighbors_directed(n, petgraph::Direction::Incoming) {
            if seen.insert(p) {
                stack.push(p);
            }
        }
    }
    seen
}

/// The managed resource instances whose pending change defers each data source's read to
/// apply, as OpenTofu's `forcePlanReadData` decides it from `ReferenceMap.dependsOn`: what its
/// `depends_on` (and its module calls') names on a resource ([`DependencyEdge::Explicit`]) and
/// the managed resources its own arguments name; every resource before what such a
/// `depends_on` reaches on a module call, variable or local
/// ([`DependencyEdge::DependsOnAncestors`]); nothing for one on an instance of a module call.
/// OpenTofu's graph has one node per resource, so a resource counts with all its instances,
/// and ancestors are taken over resources, not instances; as in OpenTofu, an instance of
/// the data source's own module other than its own does not count. Data sources waiting for
/// the same resources share one list.
pub fn data_waits(graph: &ResourceGraph) -> HashMap<NodeIndex, Arc<Vec<NodeIndex>>> {
    use petgraph::visit::EdgeRef;
    let mut index = WaitsIndex::new(graph);
    let mut out = HashMap::new();
    for d in graph.node_indices() {
        let DagNode::DataSource { config, module, .. } = &graph[d] else {
            continue;
        };
        let named = index.named(d, config, module);
        let sources = (graph.edges_directed(d, petgraph::Direction::Incoming)).map(|e| {
            let mut source = e.source();
            // A fan-out barrier's instances (see `edges_in`) are of one resource: one of them
            // counts as all.
            if graph[source].is_barrier() && *e.weight() != DependencyEdge::Ordering {
                let mut of = graph.neighbors_directed(source, petgraph::Direction::Incoming);
                source = of.next().unwrap_or(source);
            }
            let named = *e.weight() == DependencyEdge::Implicit
                && index.managed(source)
                && named.contains(graph[source].base_address());
            (source, *e.weight(), named)
        });
        let sources: Vec<_> = sources.collect();
        if let Some(w) = index.waits(d, sources) {
            out.insert(d, w);
        }
    }
    out
}

/// The managed resource instances each ephemeral instance depends on directly (by reference or
/// `depends_on`; a fan-out barrier stands for its instances): a change pending to one of them
/// defers its opening to apply, as OpenTofu's `depsPending`.
pub fn ephemeral_waits(graph: &ResourceGraph) -> HashMap<NodeIndex, Arc<Vec<NodeIndex>>> {
    let mut out = HashMap::new();
    for e in graph.node_indices() {
        if !matches!(graph[e], DagNode::Ephemeral { .. }) {
            continue;
        }
        let mut deps = Vec::new();
        for s in graph.neighbors_directed(e, petgraph::Direction::Incoming) {
            match &graph[s] {
                DagNode::Barrier { .. } => deps.extend(
                    graph
                        .neighbors_directed(s, petgraph::Direction::Incoming)
                        .filter(|&i| matches!(graph[i], DagNode::Resource { .. })),
                ),
                DagNode::Resource { .. } => deps.push(s),
                _ => {}
            }
        }
        if !deps.is_empty() {
            out.insert(e, Arc::new(deps));
        }
    }
    out
}

/// The resources and data sources of a graph by class (as configured: module path without
/// keys, mode, type, name), and what [`data_waits`] computed so far, shared.
struct WaitsIndex<'g> {
    graph: &'g ResourceGraph,
    /// Each node's class by index (outputs have none), and whether it is a managed resource.
    class_of: Vec<Option<usize>>,
    managed: Vec<bool>,
    /// Each class's instances and module path.
    members: Vec<Vec<NodeIndex>>,
    paths: Vec<String>,
    /// Every instance of the classes before some classes (and of they).
    closures: HashMap<Vec<usize>, Vec<NodeIndex>>,
    /// The resources a data source's configuration names, by class and module instance.
    named: HashMap<(usize, &'g str), Arc<HashSet<String>>>,
    /// The waits by the classes counted directly and as ancestors, and the module instance.
    shared: HashMap<WaitsKey<'g>, Arc<Vec<NodeIndex>>>,
}

/// The classes a data source counts directly and as ancestors, and its module instance.
type WaitsKey<'g> = (Vec<usize>, Vec<usize>, &'g str);

impl<'g> WaitsIndex<'g> {
    fn new(graph: &'g ResourceGraph) -> Self {
        let mut ids: HashMap<(String, bool, &str, &str), usize> = HashMap::new();
        let (mut members, mut paths): (Vec<Vec<NodeIndex>>, Vec<String>) = Default::default();
        let mut class_of = vec![None; graph.node_count()];
        let mut managed = vec![false; graph.node_count()];
        for n in graph.node_indices() {
            let (module, data, resource_type, name) = match &graph[n] {
                DagNode::Resource {
                    module,
                    resource_type,
                    name,
                    ..
                } => (module, false, resource_type, name),
                DagNode::DataSource {
                    module,
                    resource_type,
                    name,
                    ..
                } => (module, true, resource_type, name),
                DagNode::Output { .. }
                | DagNode::Barrier { .. }
                | DagNode::Check { .. }
                | DagNode::Ephemeral { .. } => continue,
            };
            let key = (
                config_path(module),
                data,
                resource_type.as_str(),
                name.as_str(),
            );
            let next = ids.len();
            let path = key.0.clone();
            let c = *ids.entry(key).or_insert(next);
            if c == members.len() {
                members.push(Vec::new());
                paths.push(path);
            }
            members[c].push(n);
            class_of[n.index()] = Some(c);
            managed[n.index()] = !data;
        }
        // A barrier stands for the resource of its instances (it is none of them).
        for n in graph.node_indices().filter(|&n| graph[n].is_barrier()) {
            let mut from = graph.neighbors_directed(n, petgraph::Direction::Incoming);
            class_of[n.index()] = from.next().and_then(|m| class_of[m.index()]);
        }
        WaitsIndex {
            graph,
            class_of,
            managed,
            members,
            paths,
            closures: HashMap::new(),
            named: HashMap::new(),
            shared: HashMap::new(),
        }
    }

    fn managed(&self, n: NodeIndex) -> bool {
        self.managed[n.index()]
    }

    /// The module path (without keys) of the class of `n`.
    fn class_path(&self, n: NodeIndex) -> Option<&str> {
        self.class_of[n.index()].map(|c| self.paths[c].as_str())
    }

    /// The managed resources the configuration of the data source `d` names, by address.
    fn named(
        &mut self,
        d: NodeIndex,
        config: &ResourceConfig,
        module: &'g str,
    ) -> Arc<HashSet<String>> {
        let Some(c) = self.class_of[d.index()] else {
            return Arc::default();
        };
        let named = self.named.entry((c, module)).or_insert_with(|| {
            let refs = direct_managed_references(config).into_iter();
            Arc::new(
                refs.map(|r| match module {
                    "" => r,
                    m => format!("{m}.{r}"),
                })
                .collect(),
            )
        });
        Arc::clone(named)
    }

    /// The waits of the data source `d` from the nodes before it: each with its edge, and
    /// whether it is a managed resource its configuration names.
    fn waits(
        &mut self,
        d: NodeIndex,
        sources: impl IntoIterator<Item = (NodeIndex, DependencyEdge, bool)>,
    ) -> Option<Arc<Vec<NodeIndex>>> {
        let graph = self.graph;
        let DagNode::DataSource { module, .. } = &graph[d] else {
            return None;
        };
        let own_class = self.class_of[d.index()]?;
        let (mut direct, mut seeds) = (Vec::new(), Vec::new());
        for (source, edge, named) in sources {
            let Some(c) = self.class_of[source.index()] else {
                continue;
            };
            let managed = self.managed[source.index()];
            let list = match edge {
                DependencyEdge::DependsOnAncestors => &mut seeds,
                DependencyEdge::Explicit if managed => &mut direct,
                DependencyEdge::Implicit if managed && named => &mut direct,
                _ => continue,
            };
            list.push(c);
        }
        // Sources come in runs from one class; sorting what is left is cheap.
        for v in [&mut direct, &mut seeds] {
            v.dedup();
            v.sort_unstable();
            v.dedup();
        }
        let key = (direct, seeds, module.as_str());
        if let Some(w) = self.shared.get(&key) {
            return Some(Arc::clone(w));
        }
        let (direct, seeds, _) = &key;
        let mut waits: Vec<NodeIndex> = (direct.iter())
            .flat_map(|&c| self.members[c].iter().copied())
            .collect();
        if !seeds.is_empty() {
            waits.extend_from_slice(self.closure(seeds));
        }
        let own = &self.paths[own_class];
        waits.retain(|w| {
            let DagNode::Resource { module: m, .. } = &graph[*w] else {
                return false;
            };
            m == module || self.class_of[w.index()].map(|c| &self.paths[c]) != Some(own)
        });
        waits.sort_unstable();
        waits.dedup();
        let waits = Arc::new(waits);
        self.shared.insert(key, Arc::clone(&waits));
        Some(waits)
    }

    /// Every instance of the classes before `seeds` and of they.
    fn closure(&mut self, seeds: &[usize]) -> &[NodeIndex] {
        let (graph, members, class_of) = (self.graph, &self.members, &self.class_of);
        self.closures.entry(seeds.to_vec()).or_insert_with(|| {
            let mut seen = vec![false; members.len()];
            for &c in seeds {
                seen[c] = true;
            }
            let mut stack = seeds.to_vec();
            let mut all = Vec::new();
            while let Some(c) = stack.pop() {
                all.extend_from_slice(&members[c]);
                for &m in &members[c] {
                    for p in graph.neighbors_directed(m, petgraph::Direction::Incoming) {
                        if let Some(pc) = class_of[p.index()].filter(|&pc| !seen[pc]) {
                            seen[pc] = true;
                            stack.push(pc);
                        }
                    }
                }
            }
            all
        })
    }
}

/// The most edges the instances of one resource get directly to what depends on every one
/// of them (see [`Builder::add_fan`]); beyond that, they go through its barrier. Graphs
/// below it are built edge for edge as without barriers, so `oxid graph` shows each edge.
const FAN_DIRECT: usize = 4096;

/// What a module call reference is written as among the references [`collect_references`]
/// gives: `"\0module\0" name "\0" index "\0" output` (index `[k]` and output may be empty),
/// so that an index holding dots or brackets is kept whole.
const MODULE_REF: &str = "\0module\0";

/// OpenTofu's refusal of a module call's `count` or `for_each` not known at plan.
const UNKNOWN_EXPANSION: &str = "Invalid count or for_each argument: the value depends on \
     resource attributes that cannot be determined until apply";

fn output_expressions(
    output: &crate::config::types::OutputConfig,
) -> impl Iterator<Item = &Expression> {
    std::iter::once(&output.value).chain(
        output
            .preconditions
            .iter()
            .flat_map(|p| [&p.condition, &p.error_message]),
    )
}

/// What a resource's instances come from: its `count`, `for_each` and `lifecycle { enabled }`.
fn expansion(r: &ResourceConfig) -> [Option<&Expression>; 3] {
    [
        r.count.as_ref(),
        r.for_each.as_ref(),
        r.lifecycle.enabled.as_ref(),
    ]
}

/// The instance address an `import` block's `to` names, its instance keys evaluated in `ctx`
/// (`each.key` and `each.value` of the block's `for_each`): `module.a["k"].aws_x.y[0]`.
fn import_address(to: &Expression, ctx: &EvalContext) -> Result<String> {
    let invalid = || {
        anyhow::anyhow!(
            "Invalid import address expression: A single static variable reference is required: \
             only attribute access and indexing with constant keys or each.key and each.value"
        )
    };
    let Expression::Reference(parts) = to else {
        return Err(invalid());
    };
    let key = |part: &str| -> Result<String> {
        let v = crate::executor::eval::eval_index(part, ctx)?
            .unmark_deep()
            .0;
        match v {
            Value::Number(n) if n.is_int() => Ok(format!("[{}]", n.text())),
            Value::String(s) => Ok(format!("[\"{s}\"]")),
            _ => Err(invalid()),
        }
    };
    let mut out = String::new();
    let mut i = 0;
    while parts.get(i).map(String::as_str) == Some("module") {
        let name = parts
            .get(i + 1)
            .filter(|n| is_identifier(n))
            .ok_or_else(invalid)?;
        out.push_str(&format!("module.{name}"));
        i += 2;
        if let Some(p) = parts.get(i).filter(|p| p.starts_with('[')) {
            out.push_str(&key(p)?);
            i += 1;
        }
        out.push('.');
    }
    if parts.get(i).map(String::as_str) == Some("data") {
        bail!("Invalid import address: Only managed resources can be imported.");
    }
    let (Some(ty), Some(name)) = (parts.get(i), parts.get(i + 1)) else {
        return Err(invalid());
    };
    if !is_identifier(ty) || !is_identifier(name) {
        return Err(invalid());
    }
    out.push_str(&format!("{ty}.{name}"));
    i += 2;
    if let Some(p) = parts.get(i).filter(|p| p.starts_with('[')) {
        out.push_str(&key(p)?);
        i += 1;
    }
    match i == parts.len() {
        true => Ok(out),
        false => Err(invalid()),
    }
}

/// OpenTofu's refusal of a reference to a data source a `check` block scopes from anywhere
/// but that check's assertions.
fn refuse_scoped_references(ws: &WorkspaceConfig, module: &str) -> Result<()> {
    let scoped: HashMap<String, &str> = (ws.checks.iter())
        .filter_map(|c| {
            let d = c.data.as_ref()?;
            Some((relative_base(d, Mode::Data), c.name.as_str()))
        })
        .collect();
    if scoped.is_empty() {
        return Ok(());
    }
    let objects = (ws.resources.iter())
        .chain(&ws.data_sources)
        .chain(&ws.ephemerals)
        .chain(ws.checks.iter().filter_map(|c| c.data.as_ref()));
    let mut exprs: Vec<(Option<&str>, &Expression)> = Vec::new();
    for r in objects {
        let lc = &r.lifecycle;
        let conditions = (lc.preconditions.iter().chain(&lc.postconditions))
            .flat_map(|c| [&c.condition, &c.error_message]);
        let all = (r.attributes.values())
            .chain(expansion(r).into_iter().flatten())
            .chain(conditions)
            .chain(&lc.replace_triggered_by)
            .chain(provisioner_expressions(r));
        exprs.extend(all.map(|e| (None, e)));
    }
    for o in &ws.outputs {
        exprs.extend(output_expressions(o).map(|e| (None, e)));
    }
    exprs.extend(ws.locals.values().map(|e| (None, e)));
    for m in &ws.modules {
        let all = (m.variables.values()).chain(call_expansion(m).into_iter().flatten());
        exprs.extend(all.map(|e| (None, e)));
    }
    for c in &ws.checks {
        let asserts = c
            .asserts
            .iter()
            .flat_map(|a| [&a.condition, &a.error_message]);
        exprs.extend(asserts.map(|e| (Some(c.name.as_str()), e)));
    }
    for (check, e) in exprs {
        for r in extract_references_from_expression(e) {
            let base = r.split('[').next().unwrap_or(&r);
            match scoped.get(base) {
                Some(own) if Some(*own) != check => {
                    let mut parts = base.splitn(3, '.').skip(1);
                    let (ty, name) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
                    let at = match module {
                        "" => String::new(),
                        m => format!("{m}: "),
                    };
                    bail!("{at}{}", crate::executor::eval::scoped_reference(ty, name));
                }
                _ => {}
            }
        }
    }
    Ok(())
}

/// What a resource carries that oxid cannot run: a `remote-exec` or `file` provisioner that
/// connects with WinRM ([`uses_winrm`]).
pub fn unsupported_of(r: &ResourceConfig) -> Vec<Unsupported> {
    (r.provisioners.iter())
        .filter(|p| uses_winrm(p, r.connection.as_ref()))
        .map(|p| Unsupported {
            what: winrm_what(p),
            when: p.when,
            location: p.location.clone(),
        })
        .collect()
}

/// Whether the `remote-exec` or `file` provisioner `p` connects with WinRM as written: `type =
/// "winrm"` in its own `connection` or, without a `type` there, in the resource's `base` (a
/// computed `type` is refused when it is applied).
pub fn uses_winrm(
    p: &crate::config::types::ProvisionerConfig,
    base: Option<&crate::config::types::ConnectionConfig>,
) -> bool {
    use crate::config::types::Value as Literal;
    let kind = (p.connection.as_ref().and_then(|c| c.kind.as_ref()))
        .or(base.and_then(|c| c.kind.as_ref()));
    p.provisioner_type != "local-exec"
        && matches!(kind, Some(Expression::Literal(Literal::String(s))) if s == "winrm")
}

/// How the refusal names a WinRM provisioner: `provisioner "remote-exec" (WinRM)`.
pub fn winrm_what(p: &crate::config::types::ProvisionerConfig) -> String {
    format!("provisioner \"{}\" (WinRM)", p.provisioner_type)
}

/// The expressions of a resource's provisioners and connection blocks (its own and theirs):
/// what they read is applied before the resource, as for its attributes.
fn provisioner_expressions(r: &ResourceConfig) -> impl Iterator<Item = &Expression> {
    let own = r.connection.iter().flat_map(|c| c.expressions());
    let provisioners = r
        .provisioners
        .iter()
        .flat_map(|p| (p.config.values()).chain(p.connection.iter().flat_map(|c| c.expressions())));
    own.chain(provisioners)
}

/// [`expansion`] of a module call.
fn call_expansion(m: &ModuleRef) -> [Option<&Expression>; 3] {
    [m.count.as_ref(), m.for_each.as_ref(), m.enabled.as_ref()]
}

/// `aws_vpc.main` or `data.aws_ami.x`.
fn relative_base(r: &ResourceConfig, mode: Mode) -> String {
    match mode {
        Mode::Managed => format!("{}.{}", r.resource_type, r.name),
        Mode::Data => format!("data.{}.{}", r.resource_type, r.name),
        Mode::Ephemeral => format!("ephemeral.{}.{}", r.resource_type, r.name),
    }
}

/// A module path without instance keys (`module.a.module.b` of `module.a[0].module.b["k"]`).
fn config_path(module: &str) -> String {
    match crate::config::address::ModuleInstance::parse(module) {
        Ok(m) => {
            m.0.iter()
                .map(|(name, _)| format!("module.{name}"))
                .collect::<Vec<_>>()
                .join(".")
        }
        Err(_) => module.to_string(),
    }
}

fn is_identifier(s: &str) -> bool {
    let mut chars = s.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

fn index_json(k: &ResourceIndex) -> serde_json::Value {
    match k {
        ResourceIndex::Count(i) => serde_json::Value::from(*i),
        ResourceIndex::ForEach(k, _) => serde_json::Value::String(k.clone()),
    }
}

/// `depends_on` must name a declared resource or data source (`count = 0` ones included), or
/// one instance of it with a literal key; nothing after.
fn check_dep(ws: &WorkspaceConfig, owner: &str, dep: &str) -> Result<()> {
    // `ephemeral.t.n`, or one instance of it: an address with the mode `ephemeral`.
    let (ephemeral, parsed) = match dep.strip_prefix("ephemeral.") {
        Some(rest) => (true, rest),
        None => (false, dep),
    };
    let Some(address) = crate::config::address::Address::parse(parsed)
        .ok()
        .filter(|a| {
            a.module.is_empty() && !(ephemeral && a.mode == crate::config::address::Mode::Data)
        })
    else {
        bail!(
            "{owner}: depends_on entry `{dep}` must name a resource, data source or module \
             call, or one instance of a resource or data source with a literal key (no \
             attributes)"
        );
    };
    let base = address.base();
    let declared = match ephemeral {
        true => (ws.ephemerals.iter()).any(|e| relative_base(e, Mode::Managed) == base),
        false => (ws.resources.iter().map(|r| relative_base(r, Mode::Managed)))
            .chain(ws.data_sources.iter().map(|d| relative_base(d, Mode::Data)))
            .any(|b| b == base),
    };
    if !declared {
        bail!(
            "{}: depends_on refers to `{}`, which is not declared in the configuration",
            owner,
            dep
        );
    }
    Ok(())
}

/// The keys of a `count` / `for_each` (`None` for neither: one instance), or `Err` with the
/// error to give when its value is not known yet. A sensitive `for_each` is refused with
/// `refuse_sensitive`; evaluation errors fail, without the run's secrets.
#[allow(clippy::type_complexity)] // the outer error fails; the inner one waits
pub fn instance_keys(
    addr: &str,
    [count, for_each, enabled]: [Option<&Expression>; 3],
    ctx: &EvalContext,
    refuse_sensitive: bool,
) -> Result<std::result::Result<Vec<Option<ResourceIndex>>, String>> {
    let masked = |e: anyhow::Error| mask_error(e, &ctx.secrets());
    if let Some(e) = enabled {
        let mut val = eval(e, ctx)
            .with_context(|| format!("{addr}: in `enabled`"))
            .map_err(masked)?;
        // A destroy takes a sensitive or ephemeral one, as a sensitive `for_each`.
        if !refuse_sensitive {
            val = val.unmark_deep().0;
        }
        return Ok(match enabled_value(addr, &val)? {
            None => Err(format!(
                "{addr}: Invalid enabled argument: The given \"enabled\" argument value is \
                 derived from a value that won't be known until the apply phase, so oxid cannot \
                 determine whether an instance of this object is declared or not."
            )),
            Some(true) => Ok(vec![None]),
            Some(false) => Ok(Vec::new()),
        });
    }
    if let Some(e) = count {
        let val = eval(e, ctx)
            .with_context(|| format!("{addr}: in `count`"))
            .map_err(masked)?;
        let (val, _) = val.unmark_deep();
        if !val.is_wholly_known() {
            return Ok(Err(unknown_expansion(addr, "count", &val)));
        }
        let n = count_value(addr, &val)?;
        return Ok(Ok((0..n).map(|i| Some(ResourceIndex::Count(i))).collect()));
    }
    if let Some(e) = for_each {
        let val = eval(e, ctx)
            .with_context(|| format!("{addr}: in `for_each`"))
            .map_err(masked)?;
        // First: no other check shows the value, but an error must not be reported before it.
        if refuse_sensitive {
            refuse_sensitive_for_each(addr, &val)?;
        }
        if refuse_sensitive && val.marks().contains(crate::cty::Marks::EPHEMERAL) {
            bail!(
                "{addr}: Invalid for_each argument: Ephemeral values, or values derived from \
                 ephemeral values, cannot be used as for_each arguments. If used, the ephemeral \
                 value could be exposed as a resource instance key."
            );
        }
        if !for_each_keys_known(&val) {
            return Ok(Err(unknown_expansion(addr, "for_each", &val)));
        }
        let keys = for_each_value(addr, val)?;
        return Ok(Ok(keys
            .into_iter()
            .map(|(k, v)| Some(ResourceIndex::ForEach(k, Arc::new(v))))
            .collect()));
    }
    Ok(Ok(vec![None]))
}

/// OpenTofu's refusal of a resource's `count` or `for_each` (`kind`) whose value `val` is not
/// known at plan.
fn unknown_expansion(addr: &str, kind: &str, val: &Value) -> String {
    let (what, then) = match (kind, val.unmarked()) {
        ("count", _) => (
            "value depends on",
            "so oxid cannot predict how many instances will be created",
        ),
        (_, Value::Set(..)) => (
            "set includes values derived from",
            "and so oxid cannot determine the full set of keys that will identify the instances \
             of this resource",
        ),
        _ => (
            "value includes keys or set values from",
            "and so oxid cannot determine what will identify the instances of this resource",
        ),
    };
    format!(
        "{addr}: Invalid {kind} argument: the \"{kind}\" {what} resource attributes that cannot \
         be determined until apply, {then}"
    )
}

/// Whether the keys of a `for_each` value are known: a map or object is (its values need not
/// be, as in OpenTofu), a set only when wholly known.
pub fn for_each_keys_known(v: &Value) -> bool {
    match v.unmarked() {
        Value::Unknown(..) => false,
        Value::Set(..) => v.is_wholly_known(),
        _ => true,
    }
}

/// The instance keys the stored rows `rows` hold for the resource or data source `address`
/// (`call`: `None`), or for the call `call` of the module instance `address`: count keys when
/// `is_count`, else for_each keys (whose `each.value` is unknown).
fn stored_keys(
    rows: &[String],
    address: &str,
    call: Option<&str>,
    is_count: bool,
) -> Vec<Option<ResourceIndex>> {
    use crate::config::address::{Address, Key, ModuleInstance};
    let caller = match call {
        Some(_) => ModuleInstance::parse(address).unwrap_or_default(),
        None => ModuleInstance::default(),
    };
    let mut keys: Vec<Key> = rows
        .iter()
        .filter_map(|row| Address::parse(row).ok())
        .filter_map(|a| match call {
            None => (Address {
                key: None,
                ..a.clone()
            }
            .to_string()
                == address)
                .then_some(a.key)
                .flatten(),
            Some(name) => {
                let path = a.module_instance().0;
                let step = path.get(caller.0.len())?;
                (path.starts_with(&caller.0) && step.0 == name)
                    .then(|| step.1.clone())
                    .flatten()
            }
        })
        .collect();
    keys.sort_by(|a, b| match (a, b) {
        (Key::Int(x), Key::Int(y)) => x.cmp(y),
        (x, y) => x.stored().cmp(&y.stored()),
    });
    keys.dedup();
    keys.into_iter()
        .filter_map(|k| match (k, is_count) {
            (Key::Int(i), true) => Some(Some(ResourceIndex::Count(i as usize))),
            (Key::Str(s), false) => Some(Some(ResourceIndex::ForEach(
                s,
                Arc::new(Value::unknown(Type::Dynamic)),
            ))),
            _ => None,
        })
        .collect()
}

/// As Terraform does, every resource a `create_before_destroy` resource depends on,
/// transitively, is create_before_destroy too: an old dependency must outlive the
/// replacement of what uses it, or its destroy would wait on its own replacement (a cycle).
fn propagate_create_before_destroy(graph: &mut ResourceGraph) {
    let mut stack: Vec<NodeIndex> = graph
        .node_indices()
        .filter(|&i| {
            matches!(&graph[i], DagNode::Resource { config, .. }
                if config.lifecycle.create_before_destroy)
        })
        .collect();
    let mut deps = HashSet::new();
    while let Some(i) = stack.pop() {
        for dep in graph.neighbors_directed(i, petgraph::Direction::Incoming) {
            if deps.insert(dep) {
                stack.push(dep);
            }
        }
    }
    for i in deps {
        if let DagNode::Resource { config, .. } = &mut graph[i] {
            config.lifecycle.create_before_destroy = true;
        }
    }
}

/// Resolve a dependency address (relative to the module instance `module`) to node indices.
/// Tries exact match first, then base_address.
fn resolve_dep_indices(
    module: &str,
    dep: &str,
    node_map: &HashMap<String, NodeIndex>,
    base_to_indices: &HashMap<String, Vec<NodeIndex>>,
) -> Vec<NodeIndex> {
    let abs = absolute(module, dep);
    // Exact match (e.g. "aws_vpc.main" or "aws_instance.main[0]")
    if let Some(&idx) = node_map.get(abs.as_ref()) {
        return vec![idx];
    }
    // Base address match (e.g. "aws_instance.main" resolves to all expanded instances)
    if let Some(indices) = base_to_indices.get(abs.as_ref()) {
        return indices.clone();
    }
    // An instance that is not configured (`x[0]` of a resource without `count`): wait for the
    // whole resource rather than for nothing.
    if let Some((base, _)) = dep.split_once('[') {
        return resolve_dep_indices(module, base, node_map, base_to_indices);
    }
    vec![]
}

/// The nodes an expression reference (`aws_vpc.main`, or `aws_instance.web[<index>]` as
/// [`collect_references`] gives it) of the module instance `module` needs, for the instance
/// `at` of the referring resource. With `exact`, an index known before planning (a literal,
/// `count.index`, `each.key`, `each.value`) that names a configured instance links that
/// instance only, as evaluation reads only it; any other index links every instance.
fn resolve_ref_indices(
    module: &str,
    reference: &str,
    at: Option<&ResourceIndex>,
    exact: bool,
    node_map: &HashMap<String, NodeIndex>,
    base_to_indices: &HashMap<String, Vec<NodeIndex>>,
) -> Vec<NodeIndex> {
    let Some((base, index)) = reference.strip_suffix(']').and_then(|r| r.split_once('[')) else {
        return resolve_dep_indices(module, reference, node_map, base_to_indices);
    };
    let instance = static_key(index, at)
        .filter(|_| exact)
        .and_then(|key| crate::executor::eval::instance_address(base, &key).ok())
        .and_then(|address| node_map.get(absolute(module, &address).as_ref()));
    match instance {
        Some(&idx) => vec![idx],
        None => resolve_dep_indices(module, base, node_map, base_to_indices),
    }
}

/// The instance key an index expression (the text between the brackets) evaluates to in
/// the instance `at`, when it is known before planning. Mirrors `eval_index`.
fn static_key(index: &str, at: Option<&ResourceIndex>) -> Option<serde_json::Value> {
    use serde_json::Value as Json;
    match (index, at) {
        ("count.index", Some(ResourceIndex::Count(i))) => Some(Json::from(*i)),
        ("each.key", Some(ResourceIndex::ForEach(k, _))) => Some(Json::String(k.clone())),
        // As `EvalContext::with_index` sets `each.value`: a key only when a string or a whole
        // number.
        ("each.value", Some(ResourceIndex::ForEach(_, v))) => match v.unmarked() {
            Value::String(s) => Some(Json::String(s.to_string())),
            Value::Number(n) => n.as_i64().filter(|i| *i >= 0).map(Json::from),
            _ => None,
        },
        ("count.index" | "each.key" | "each.value", _) => None,
        _ => match index.parse::<u64>() {
            Ok(n) => Some(Json::from(n)),
            Err(_) => match crate::hcl::parser::parse_expression_str(index).ok()? {
                Expression::Literal(crate::config::types::Value::String(s)) => {
                    Some(Json::String(s))
                }
                _ => None,
            },
        },
    }
}

/// Resources whose `count` or `for_each` is known to be empty before anything is planned:
/// `count = 0`, `for_each = {}`, or one over a splat of such a resource (worked out in
/// passes until nothing changes).
pub fn statically_empty(
    workspace: &WorkspaceConfig,
    var_values: &HashMap<String, Value>,
) -> HashSet<String> {
    let mut empty = HashSet::new();
    let all = (workspace.resources.iter().map(|r| (r, Mode::Managed)))
        .chain(workspace.data_sources.iter().map(|d| (d, Mode::Data)));
    let multi: Vec<(String, &ResourceConfig)> = all
        .filter(|(r, _)| r.count.is_some() || r.for_each.is_some())
        .map(|(r, mode)| (relative_base(r, mode), r))
        .collect();
    loop {
        let ctx = EvalContext::plan_only(var_values.clone()).with_scope(Arc::new(
            EvalScope::from_workspace(workspace).with_empty(&empty),
        ));
        let before = empty.len();
        for (base, r) in &multi {
            if empty.contains(base) {
                continue;
            }
            let keys = instance_keys(
                base,
                [r.count.as_ref(), r.for_each.as_ref(), None],
                &ctx,
                false,
            );
            if matches!(keys, Ok(Ok(k)) if k.is_empty()) {
                empty.insert(base.clone());
            }
        }
        if empty.len() == before {
            return empty;
        }
    }
}

/// What a `lifecycle { enabled }` value `val` of `addr` says: one instance (`true`), none
/// (`false`), or not known yet (`None`); OpenTofu's errors for a sensitive, ephemeral, null or
/// non-bool value (none shows the value).
pub fn enabled_value(addr: &str, val: &Value) -> Result<Option<bool>> {
    let unsuitable = |why: &str| {
        anyhow::anyhow!(
            "{addr}: Invalid enabled argument: The given \"enabled\" argument value is \
             unsuitable: {why}."
        )
    };
    let (inner, marks) = val.clone().unmark_deep();
    if marks.contains(crate::cty::Marks::SENSITIVE) {
        bail!(
            "{addr}: Invalid enabled argument: Sensitive values, or values derived from \
             sensitive values, cannot be used in \"enabled\" arguments. If used, the sensitive \
             value would be exposed by whether an instance is present."
        );
    }
    if marks.contains(crate::cty::Marks::EPHEMERAL) {
        return Err(unsuitable("the given value is ephemeral"));
    }
    if !inner.is_known() {
        return Ok(None);
    }
    if inner.is_null() {
        return Err(unsuitable("the given value is null"));
    }
    match crate::cty::convert(&inner, &Type::Bool) {
        Ok(Value::Bool(b)) => Ok(Some(b)),
        _ => Err(unsuitable("a bool is required")),
    }
}

/// The number of instances a known, unmarked `count` value `val` of `addr` gives.
pub fn count_value(addr: &str, val: &Value) -> Result<usize> {
    // OpenTofu's messages, which never show the value (it may be sensitive).
    if val.is_null() {
        bail!(
            "{addr}: Invalid count argument: The given \"count\" argument value is null. An \
             integer is required."
        );
    }
    let n = match crate::cty::convert(val, &Type::Number) {
        Ok(Value::Number(n)) => n,
        Ok(_) => unreachable!("a known number"),
        Err(e) => bail!("{addr}: Incorrect value type: Invalid expression value: {e}."),
    };
    match n.as_i64().filter(|_| n.is_int()) {
        None => bail!(
            "{addr}: Invalid count argument: The given \"count\" argument value is unsuitable: \
             value must be a whole number, between -9223372036854775808 and \
             9223372036854775807."
        ),
        Some(i) if i < 0 => bail!(
            "{addr}: Invalid count argument: The given \"count\" argument value is unsuitable: \
             must be greater than or equal to zero."
        ),
        Some(i) => Ok(i as usize),
    }
}

/// Add a node's address, refusing one already taken: two nodes at one address would plan and
/// create the same object twice.
fn insert_node(
    node_map: &mut HashMap<String, NodeIndex>,
    address: String,
    idx: NodeIndex,
) -> Result<()> {
    if node_map.contains_key(&address) {
        bail!("{address}: declared more than once (each address must be unique)");
    }
    node_map.insert(address, idx);
    Ok(())
}

/// Fails with OpenTofu's "Invalid for_each argument" when the `for_each` value `v` of `addr` is
/// itself sensitive (a set holding a sensitive element is: its elements' marks are the set's;
/// marks inside a map stay on each value), so that a key made from a secret shows nowhere.
pub fn refuse_sensitive_for_each(addr: &str, v: &Value) -> Result<()> {
    if v.marks().contains(crate::cty::Marks::SENSITIVE) {
        bail!(
            "{addr}: Invalid for_each argument\n\n\
             Sensitive values, or values derived from sensitive values, cannot be used as \
             for_each arguments. If used, the sensitive value could be exposed as a resource \
             instance key."
        );
    }
    Ok(())
}

/// Evaluate the for_each expression and return its keys and `each.value`s, or None if not
/// set: a map or object's elements by key (their values may be unknown), or a set of strings'
/// elements, each its own value. `refuse_sensitive`: a sensitive value is refused (see
/// [`refuse_sensitive_for_each`]); a destroy takes it.
pub fn evaluate_for_each(
    resource: &ResourceConfig,
    ctx: &EvalContext,
    refuse_sensitive: bool,
) -> Result<Option<Vec<(String, Value)>>> {
    let Some(ref for_each_expr) = resource.for_each else {
        return Ok(None);
    };
    let addr = format!("{}.{}", resource.resource_type, resource.name);
    let val = eval(for_each_expr, ctx).with_context(|| format!("{}: in `for_each`", addr))?;
    // First: no other check shows the value, but an error must not be reported before it.
    if refuse_sensitive {
        refuse_sensitive_for_each(&addr, &val)?;
    }
    if !for_each_keys_known(&val) {
        bail!("{}", unknown_expansion(&addr, "for_each", &val));
    }
    for_each_value(&addr, val).map(Some)
}

/// The keys and `each.value`s a known `for_each` value `val` of `addr` gives (a sensitive one
/// is refused first, where it must be, by [`refuse_sensitive_for_each`]).
pub fn for_each_value(addr: &str, val: Value) -> Result<Vec<(String, Value)>> {
    let unsuitable = |what: String| {
        anyhow::anyhow!(
            "{addr}: Invalid for_each argument: The given \"for_each\" argument value is \
             unsuitable: {what}"
        )
    };
    // A sensitive `for_each` is refused above; marks inside stay on each value.
    let (val, marks) = val.unmark();
    match val {
        Value::Map(_, m) | Value::Object(m) => Ok(m
            .iter()
            .map(|(k, v)| (k.clone(), v.clone().mark(marks)))
            .collect()),
        Value::Set(Type::String | Type::Dynamic, items) => items
            .iter()
            .map(|v| match v.unmarked() {
                Value::String(s) => Ok((s.to_string(), v.clone().mark(marks))),
                _ => Err(unsuitable(
                    "\"for_each\" sets must not contain null values.".into(),
                )),
            })
            .collect::<Result<Vec<_>>>(),
        Value::Set(ety, _) => Err(unsuitable(format!(
            "\"for_each\" supports sets of strings, but you have provided a set containing type \
             {}.",
            ety.friendly_name()
        ))),
        Value::List(..) | Value::Tuple(_) => Err(unsuitable(format!(
            "the \"for_each\" argument must be a map, or set of strings, and you have provided \
             a value of type {}. Use toset(...) to make a set of strings.",
            val.ty().friendly_name()
        ))),
        Value::Null(_) => Err(unsuitable(
            "the given \"for_each\" argument value is null.".into(),
        )),
        other => Err(unsuitable(format!(
            "the \"for_each\" argument must be a map, or set of strings, and you have provided \
             a value of type {}.",
            other.ty().friendly_name()
        ))),
    }
}

/// Replace `local.NAME` markers with the resource references those locals use,
/// transitively. Cycles are reported by evaluation, so they are simply cut here.
fn resolve_through_locals(refs: Vec<String>, locals: &HashMap<String, Expression>) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut stack = refs;
    while let Some(r) = stack.pop() {
        match r.strip_prefix("local.") {
            Some(name) => {
                if seen.insert(name.to_string()) {
                    if let Some(expr) = locals.get(name) {
                        stack.extend(extract_references_from_expression(expr));
                    }
                }
            }
            None => out.push(r),
        }
    }
    out
}

/// The ephemeral resources (`ephemeral.t.n`) the expressions `exprs` of the module `ws` read,
/// through its locals too, sorted.
pub fn ephemeral_references<'e>(
    ws: &WorkspaceConfig,
    exprs: impl Iterator<Item = &'e Expression>,
) -> Vec<String> {
    let refs = exprs.flat_map(extract_references_from_expression).collect();
    let mut out: Vec<String> = (resolve_through_locals(refs, &ws.locals).into_iter())
        .filter(|r| r.starts_with("ephemeral."))
        .collect();
    out.sort_unstable();
    out.dedup();
    out
}

/// The managed resources (`type.name`, relative to its module) the configuration of `r` names
/// itself, not through variables, locals or module outputs (OpenTofu's `dataDependsOn`: a
/// pending change to one of them makes a data source read at apply).
pub fn direct_managed_references(r: &ResourceConfig) -> HashSet<String> {
    let lc = &r.lifecycle;
    let conditions = (lc.preconditions.iter().chain(&lc.postconditions))
        .flat_map(|c| [&c.condition, &c.error_message]);
    let mut refs = extract_references_from_attributes(&r.attributes);
    for expr in (expansion(r).into_iter().flatten())
        .chain(conditions)
        .chain(provisioner_expressions(r))
    {
        refs.extend(extract_references_from_expression(expr));
    }
    refs.into_iter()
        .filter(|r| {
            !["var.", "local.", "data.", "ephemeral.", MODULE_REF]
                .iter()
                .any(|p| r.starts_with(p))
        })
        .map(|r| match r.split_once('[') {
            Some((base, _)) => base.to_string(),
            None => r,
        })
        .collect()
}

/// Extract resource references from a map of attributes.
fn extract_references_from_attributes(attrs: &HashMap<String, Expression>) -> Vec<String> {
    let mut refs = Vec::new();
    for expr in attrs.values() {
        refs.extend(extract_references_from_expression(expr));
    }
    refs
}

/// Extract resource addresses referenced in an expression.
/// e.g. Reference(["aws_vpc", "main", "id"]) → "aws_vpc.main"
fn extract_references_from_expression(expr: &Expression) -> Vec<String> {
    let mut refs = Vec::new();
    collect_references(expr, &mut refs);
    refs
}

fn collect_references(expr: &Expression, refs: &mut Vec<String>) {
    match expr {
        Expression::Reference(parts) => {
            // References inside index brackets, e.g. var.m[aws_vpc.m.id]
            for part in parts.iter().filter(|p| p.starts_with('[') && *p != "[*]") {
                if let Ok(inner) =
                    crate::hcl::parser::parse_expression_str(&part[1..part.len() - 1])
                {
                    collect_references(&inner, refs);
                }
            }
            if parts.len() >= 2 {
                let first = &parts[0];
                // Skip "var.", "each.", "count.", "path.", "terraform."; locals are
                // returned as `local.NAME` and expanded by resolve_through_locals.
                match first.as_str() {
                    "each" | "count" | "path" | "terraform" | "self" => {}
                    // A child's variable: resolved through its call's argument.
                    "var" => refs.push(format!("var.{}", parts[1])),
                    "local" => refs.push(format!("local.{}", parts[1])),
                    // Resolved through the block's own expressions: it has no node.
                    "ephemeral" if parts.len() >= 3 => {
                        refs.push(format!("ephemeral.{}.{}", parts[1], parts[2]))
                    }
                    "data" if parts.len() >= 3 => {
                        let base = format!("data.{}.{}", parts[1], parts[2]);
                        match parts.get(3) {
                            Some(i) if i.starts_with('[') && i != "[*]" => {
                                refs.push(format!("{base}{i}"))
                            }
                            _ => refs.push(base),
                        }
                    }
                    "module" => {
                        // `module.c`, `module.c[k]`, `module.c.o`, `module.c[k].o`; a splat
                        // reads every instance.
                        let (index, output) = match parts.get(2) {
                            Some(i) if i.starts_with('[') => {
                                let i = if i == "[*]" { "" } else { i.as_str() };
                                (i, parts.get(3).filter(|o| !o.starts_with('[')))
                            }
                            other => ("", other),
                        };
                        let output = output.map(String::as_str).unwrap_or_default();
                        refs.push(format!("{MODULE_REF}{}\0{index}\0{output}", parts[1]));
                    }
                    _ => {
                        // resource_type.name, with its instance index if one follows
                        let base = format!("{}.{}", parts[0], parts[1]);
                        match parts.get(2) {
                            Some(i) if i.starts_with('[') && i != "[*]" => {
                                refs.push(format!("{base}{i}"))
                            }
                            _ => refs.push(base),
                        }
                    }
                }
            }
        }
        Expression::Literal(val) => {
            // Scan literal values for embedded ${...} references (from nested blocks)
            collect_references_from_value(val, refs);
        }
        Expression::FunctionCall { args, .. } => {
            for arg in args {
                collect_references(arg, refs);
            }
        }
        Expression::Conditional {
            condition,
            true_val,
            false_val,
        } => {
            collect_references(condition, refs);
            collect_references(true_val, refs);
            collect_references(false_val, refs);
        }
        Expression::ForExpr {
            collection,
            key_expr,
            value_expr,
            condition,
            key_var,
            val_var,
            ..
        } => {
            collect_references(collection, refs);
            let start = refs.len();
            if let Some(k) = key_expr {
                collect_references(k, refs);
            }
            collect_references(value_expr, refs);
            if let Some(c) = condition {
                collect_references(c, refs);
            }
            // `for count, each in ...` shadows `count` / `each`: those indexes are not the
            // instance's, so the references inside need every instance.
            let shadows = |v: &str| v == "count" || v == "each";
            if shadows(val_var) || key_var.as_deref().is_some_and(shadows) {
                for r in &mut refs[start..] {
                    if let Some(rest) = r.strip_prefix(MODULE_REF) {
                        let mut parts = rest.splitn(3, '\0');
                        let (name, _, output) = (parts.next(), parts.next(), parts.next());
                        let (name, output) = (name.unwrap_or_default(), output.unwrap_or_default());
                        *r = format!("{MODULE_REF}{name}\0\0{output}");
                    } else if let Some(i) = r.find('[') {
                        r.truncate(i);
                    }
                }
            }
        }
        Expression::Template(parts) => {
            for e in parts
                .iter()
                .flat_map(crate::config::types::TemplatePart::expressions)
            {
                collect_references(e, refs);
            }
        }
        Expression::Index { collection, key } => {
            collect_references(collection, refs);
            collect_references(key, refs);
        }
        Expression::GetAttr { object, .. } => {
            collect_references(object, refs);
        }
        Expression::BinaryOp { left, right, .. } => {
            collect_references(left, refs);
            collect_references(right, refs);
        }
        Expression::UnaryOp { operand, .. } => {
            collect_references(operand, refs);
        }
        Expression::Splat { source, each } => {
            collect_references(source, refs);
            collect_references(each, refs);
        }
        Expression::DynamicBlocks {
            for_each, content, ..
        } => {
            collect_references(for_each, refs);
            collect_references(content, refs);
        }
    }
}

/// Extract resource references from `${...}` interpolation strings embedded in literal values.
/// This handles nested blocks (like `route { gateway_id = aws_internet_gateway.main.id }`)
/// which get parsed as Literal values containing `${type.name.attr}` strings.
fn collect_references_from_value(val: &crate::config::types::Value, refs: &mut Vec<String>) {
    use crate::config::types::Value;
    match val {
        Value::String(s) => {
            // Scan for ${...} patterns
            let mut remaining = s.as_str();
            while let Some(start) = remaining.find("${") {
                if let Some(end) = remaining[start + 2..].find('}') {
                    let ref_str = &remaining[start + 2..start + 2 + end];
                    // Extract resource references from the interpolation.
                    // Handle function calls by scanning for resource-like refs.
                    extract_refs_from_interpolation(ref_str, refs);
                    remaining = &remaining[start + 2 + end + 1..];
                } else {
                    break;
                }
            }
        }
        Value::List(items) => {
            for item in items {
                collect_references_from_value(item, refs);
            }
        }
        Value::Map(entries) => {
            for (k, v) in entries {
                // A key expression (`(data.x.y.id) = ...`) is kept as `${...}` text.
                if k.contains("${") {
                    collect_references_from_value(&Value::String(k.clone()), refs);
                }
                collect_references_from_value(v, refs);
            }
        }
        Value::Expr(expr) => collect_references(expr, refs),
        _ => {}
    }
}

/// Extract resource references from an interpolation string.
/// Handles both simple refs like `aws_vpc.main.id` and function calls
/// like `concat(aws_subnet.private[*].id, aws_subnet.public[*].id)`.
fn extract_refs_from_interpolation(s: &str, refs: &mut Vec<String>) {
    // Split on word boundaries to find resource-like references (type.name patterns).
    // We look for sequences of word chars separated by dots that look like resource addresses.
    let skip = [
        "each",
        "count",
        "path",
        "terraform",
        "self",
        "null",
        "true",
        "false",
    ];

    // Tokenize: split on anything that isn't a word char, dot, or bracket content
    // Simple approach: split on commas, parens, spaces, then process each token
    for token in s.split([',', '(', ')', ' ']) {
        let token = token.trim();
        if token.is_empty() {
            continue;
        }
        // Strip leading/trailing brackets for splat-like tokens
        let parts: Vec<&str> = token.split('.').collect();
        if parts.len() >= 2 {
            // Strip any [.*] from the resource name part
            let type_name = parts[0].split('[').next().unwrap_or(parts[0]);
            let name = parts[1].split('[').next().unwrap_or(parts[1]);
            if type_name.is_empty() || name.is_empty() {
                continue;
            }
            match type_name {
                t if skip.contains(&t) => {}
                "local" => refs.push(format!("local.{}", name)),
                "var" => refs.push(format!("var.{}", name)),
                "module" => {
                    let output = parts.get(2).map(|o| o.split('[').next().unwrap_or(o));
                    let output = output.unwrap_or_default();
                    refs.push(format!("{MODULE_REF}{name}\0\0{output}"));
                }
                "data" if parts.len() >= 3 => {
                    let data_name = parts[2].split('[').next().unwrap_or(parts[2]);
                    refs.push(format!("data.{}.{}", name, data_name));
                }
                _ => {
                    // Looks like a resource reference
                    if type_name.contains('_') || parts.len() >= 3 {
                        refs.push(format!("{}.{}", type_name, name));
                    }
                }
            }
        }
    }
}

/// Resolve the provider source for a resource.
/// Uses `provider_ref` if set, otherwise derives from resource type prefix.
/// The provider local name a resource uses (`provider = aws.west` → `aws`, else the type prefix).
pub fn provider_local_name(resource: &ResourceConfig) -> &str {
    match resource.provider_ref {
        Some(ref provider_ref) => split_provider_key(provider_ref)
            .0
            .split('.')
            .next()
            .unwrap_or(provider_ref),
        None => resource
            .resource_type
            .split('_')
            .next()
            .unwrap_or(&resource.resource_type),
    }
}

/// The provider instance a resource uses: its source, plus `.alias` for `provider = aws.west`
/// (see [`crate::provider::manager::instance_source`]). For `aws.r[each.key]` (a provider
/// `for_each`), the configuration `source.r`: the graph builder adds the instance key.
pub fn resolve_provider_source(
    resource: &ResourceConfig,
    provider_map: &HashMap<String, String>,
) -> String {
    if let Some(ref provider_ref) = resource.provider_ref {
        let provider_ref = split_provider_key(provider_ref).0;
        let (base, alias) = match provider_ref.split_once('.') {
            Some((base, alias)) => (base, Some(alias)),
            None => (provider_ref, None),
        };
        let source = provider_map
            .get(base)
            .cloned()
            .unwrap_or_else(|| default_source(base));
        crate::provider::manager::instance_source(&source, alias)
    } else {
        // Derive from resource type: "aws_vpc" → "aws"
        let prefix = resource
            .resource_type
            .split('_')
            .next()
            .unwrap_or(&resource.resource_type);
        provider_map
            .get(prefix)
            .cloned()
            .unwrap_or_else(|| default_source(prefix))
    }
}

/// A provider reference as written (`aws.r[each.key]`, `aws.r["x"]`) as the configuration
/// (`aws.r`) and the instance key's expression text (`each.key`, `"x"`), if any.
pub fn split_provider_key(reference: &str) -> (&str, Option<&str>) {
    match reference.split_once('[') {
        Some((config, key)) => (config, Some(key.strip_suffix(']').unwrap_or(key))),
        None => (reference, None),
    }
}

/// The instance of the provider `for_each` configuration `configuration` (`hashicorp/aws.r`)
/// that the key expression `key` (`each.key`) selects in `ctx`: `hashicorp/aws.r["x"]`.
pub fn keyed_instance(configuration: &str, key: &str, ctx: &EvalContext) -> Result<String> {
    let bad = |why: String| {
        anyhow::anyhow!("Invalid provider instance key: the key `{key}` of {configuration} {why}")
    };
    let expr = crate::hcl::parser::parse_expression_str(key).map_err(|e| bad(format!("{e:#}")))?;
    let v = eval(&expr, ctx).map_err(|e| bad(format!("{e:#}")))?;
    // Before the marks are dropped: a key shows in addresses and state.
    let marks = v.clone().unmark_deep().1;
    for (mark, what) in [
        (crate::cty::Marks::SENSITIVE, "a sensitive"),
        (crate::cty::Marks::EPHEMERAL, "an ephemeral"),
    ] {
        if marks.contains(mark) {
            bail!(
                "Invalid provider instance key: A provider instance key must not be derived \
                 from {what} value."
            );
        }
    }
    match crate::cty::convert(v.unmarked(), &Type::String) {
        Ok(Value::String(k)) => Ok(format!("{configuration}{}", provider_key_text(&k))),
        _ => Err(bad(format!(
            "must be a known string, not {}",
            v.ty().friendly_name()
        ))),
    }
}

/// A provider instance key as OpenTofu writes it in addresses: `["k"]`, with `"` and `\`
/// escaped.
pub fn provider_key_text(key: &str) -> String {
    format!("[{}]", serde_json::Value::from(key))
}

/// The instances of the provider `for_each` configuration `p` (OpenTofu 1.9): its keys and
/// `each.value`s, from variables and locals only (see [`refuse_dynamic_provider_for_each`]).
/// `None` without `for_each`.
pub fn provider_instances(
    p: &crate::config::types::ProviderConfig,
    locals: &HashMap<String, Expression>,
    ctx: &EvalContext,
) -> Result<Option<Vec<(String, Value)>>> {
    let Some(e) = &p.for_each else {
        return Ok(None);
    };
    refuse_dynamic_provider_for_each(p, locals)?;
    let addr = format!(
        "provider.{}.{}",
        p.name,
        p.alias.as_deref().unwrap_or_default()
    );
    let v = eval(e, ctx).with_context(|| format!("{addr}: in `for_each`"))?;
    refuse_sensitive_for_each(&addr, &v)?;
    if !v.is_wholly_known() {
        bail!("{}", unknown_expansion(&addr, "for_each", &v));
    }
    for_each_value(&addr, v).map(Some)
}

/// OpenTofu's refusal of a provider `for_each` that reads anything but variables and locals
/// (a resource, data source or module output, directly or through locals): it must be known
/// before anything is planned.
fn refuse_dynamic_provider_for_each(
    p: &crate::config::types::ProviderConfig,
    locals: &HashMap<String, Expression>,
) -> Result<()> {
    let Some(e) = &p.for_each else {
        return Ok(());
    };
    let refs = resolve_through_locals(extract_references_from_expression(e), locals);
    let Some(r) = refs.iter().find(|r| !r.starts_with("var.")) else {
        return Ok(());
    };
    let shown = match r.strip_prefix(MODULE_REF) {
        Some(m) => format!("module.{}", m.split('\0').next().unwrap_or_default()),
        None => r.split('[').next().unwrap_or(r).to_string(),
    };
    bail!(
        "provider \"{}\": Dynamic value in static context: Unable to use {shown} in static \
         context, which is required by provider.{}.{}.for_each",
        p.name,
        p.name,
        p.alias.as_deref().unwrap_or_default()
    )
}

/// OpenTofu's warnings for a managed resource or module call of the root module whose `for_each` is
/// the `for_each` of the provider configuration whose instances it selects by key: removing an
/// element would remove the provider instance with the objects it must destroy. As (summary,
/// detail).
pub fn provider_for_each_warnings(root: &WorkspaceConfig) -> Vec<(String, String)> {
    let for_each_of = |reference: &str| {
        let (name, alias) = split_alias(split_provider_key(reference).0);
        (root.providers.iter())
            .find(|p| p.name == name && p.alias.as_deref() == alias)
            .and_then(|p| p.for_each.as_ref())
    };
    let keyed = |reference: &str| split_provider_key(reference).1.is_some();
    // OpenTofu's check compares expressions that read something.
    let same = |a: Option<&Expression>, b: Option<&Expression>| {
        a.is_some_and(|a| Some(a) == b && !extract_references_from_expression(a).is_empty())
    };
    let mut out = Vec::new();
    let mut warn = |what: &str, target: String| {
        out.push((
            format!("Provider configuration for_each matches {what}"),
            format!(
                "This provider configuration uses the same for_each expression as a {what}, \
                 which means that subsequent removal of elements from this collection would \
                 cause a planning error.\n\nOpenTofu relies on a provider instance to destroy \
                 resource instances that are associated with it, and so the provider instance \
                 must outlive all of its resource instances by at least one plan/apply round. \
                 For removal of instances to succeed in future you must structure the \
                 configuration so that the provider block's for_each expression can produce a \
                 superset of the instances of the resources associated with the provider \
                 configuration. Refer to the OpenTofu documentation for specific \
                 suggestions.\n\nTo destroy this object before removing the provider \
                 configuration, consider first performing a targeted destroy:\n    oxid apply \
                 -destroy -target={target}"
            ),
        ));
    };
    for r in &root.resources {
        let Some(reference) = r.provider_ref.as_deref().filter(|p| keyed(p)) else {
            continue;
        };
        if same(r.for_each.as_ref(), for_each_of(reference)) {
            warn("resource", format!("{}.{}", r.resource_type, r.name));
        }
    }
    for m in &root.modules {
        let matches = (m.providers.values())
            .any(|reference| keyed(reference) && same(m.for_each.as_ref(), for_each_of(reference)));
        if matches {
            warn("module", format!("module.{}", m.name));
        }
    }
    out
}

/// The source of the provider local name `name` without `required_providers`:
/// `hashicorp/<name>`, and for `terraform` the built-in provider (`terraform_data`).
pub fn default_source(name: &str) -> String {
    match name {
        "terraform" => crate::executor::builtin_provider::SOURCE.to_string(),
        _ => format!("hashicorp/{name}"),
    }
}

// ─── Providers in modules ───────────────────────────────────────────────────

/// A provider source compared by registry address (`hashicorp/aws` and
/// `registry.terraform.io/hashicorp/aws` are one provider).
fn provider_fqn(source: &str) -> String {
    let s = source.to_ascii_lowercase();
    match s.matches('/').count() {
        1 => format!("registry.terraform.io/{s}"),
        _ => s,
    }
}

/// `aws.west` as (`aws`, `Some("west")`).
fn split_alias(name: &str) -> (&str, Option<&str>) {
    match name.split_once('.') {
        Some((n, a)) => (n, Some(a)),
        None => (name, None),
    }
}

/// The provider configurations each module of a configuration tree can use (design 0002,
/// 4.3), as OpenTofu resolves them (`ProviderTransformer`, `validateProviderConfigs`): a
/// module's own `provider` blocks, then what its call's `providers` passes, then for a
/// default (unaliased) configuration the caller's of the same provider, up to the root. An
/// aliased configuration is never inherited.
pub struct ModuleProviders {
    /// By module path without instance keys.
    by_path: HashMap<String, ProviderTable>,
}

struct ProviderTable {
    /// The caller's module path (`None` at the root).
    parent: Option<String>,
    /// Local name to source (`required_providers` and `provider` blocks).
    local: HashMap<String, String>,
    /// By provider and alias: the provider instance (see
    /// [`crate::provider::manager::instance_source`]); one configured in a child is written
    /// as tfstate writes it, `module.net.provider["hashicorp/aws"]` (plus `.alias`).
    configs: HashMap<(String, Option<String>), String>,
    /// The configurations with `for_each` (the root's), by provider and alias.
    instanced: HashSet<(String, Option<String>)>,
    /// The configurations a call passed as one instance of a `for_each` configuration
    /// (`aws = aws.r[each.key]`), by provider and alias: the module path of the call's child
    /// (its context gives the key) and the key's expression text.
    keyed: HashMap<(String, Option<String>), (String, String)>,
}

impl ProviderTable {
    fn source(&self, name: &str) -> String {
        self.local
            .get(name)
            .cloned()
            .unwrap_or_else(|| default_source(name))
    }
}

impl ModuleProviders {
    /// The tables of every module of `root`, whose provider map is `provider_map`, checked as
    /// OpenTofu checks them: a passed configuration must exist in the caller and be of the
    /// child's provider, a child's non-empty `provider` block cannot also be passed, a
    /// `configuration_aliases` entry must be configured or passed, and a call with `count`,
    /// `for_each` or `depends_on` cannot reach a module with its own `provider` block.
    pub fn new(root: &WorkspaceConfig, provider_map: &HashMap<String, String>) -> Result<Self> {
        let mut configs = HashMap::new();
        if let Some(tf) = &root.terraform_settings {
            for (name, req) in &tf.required_providers {
                let source = provider_map.get(name).unwrap_or(&req.source);
                configs.insert((provider_fqn(source), None), source.clone());
            }
        }
        let mut table = ProviderTable {
            parent: None,
            local: provider_map.clone(),
            configs,
            instanced: HashSet::new(),
            keyed: HashMap::new(),
        };
        for p in &root.providers {
            refuse_dynamic_provider_for_each(p, &root.locals)?;
            let source = table.source(&p.name);
            let instance = crate::provider::manager::instance_source(&source, p.alias.as_deref());
            let key = (provider_fqn(&source), p.alias.clone());
            if p.for_each.is_some() {
                table.instanced.insert(key.clone());
            }
            table.configs.insert(key, instance);
        }
        refuse_provider_selections(&table, root)?;
        let mut by_path = HashMap::new();
        by_path.insert(String::new(), table);
        let mut out = Self { by_path };
        out.add_children(root, "")?;
        Ok(out)
    }

    fn add_children(&mut self, ws: &WorkspaceConfig, path: &str) -> Result<()> {
        for m in &ws.modules {
            let Some(child) = m.child.as_deref() else {
                continue;
            };
            let child_path = absolute(path, &format!("module.{}", m.name)).into_owned();
            let table = self.child_table(path, &child_path, m, child)?;
            refuse_provider_selections(&table, child)?;
            self.by_path.insert(child_path.clone(), table);
            self.add_children(child, &child_path)?;
        }
        Ok(())
    }

    fn child_table(
        &self,
        caller: &str,
        path: &str,
        m: &ModuleRef,
        child: &WorkspaceConfig,
    ) -> Result<ProviderTable> {
        let parent = &self.by_path[caller];
        let caller_text = match caller {
            "" => "the root module",
            c => c,
        };
        let repeated = m.count.is_some() || m.for_each.is_some() || m.enabled.is_some();
        if (repeated || !m.depends_on.is_empty()) && has_provider_blocks(child) {
            bail!(
                "{path}: Module is incompatible with count, for_each, enabled and depends_on: the \
                 module is a legacy module which contains its own local provider \
                 configurations, and so calls to it may not use the count, for_each or \
                 depends_on arguments"
            );
        }
        let mut table = ProviderTable {
            parent: Some(caller.to_string()),
            local: crate::executor::engine::build_provider_map(child),
            configs: HashMap::new(),
            instanced: HashSet::new(),
            keyed: HashMap::new(),
        };
        for p in &child.providers {
            // shortcut: a module's own `for_each` provider block is refused (OpenTofu takes
            // it); configure the instances in the root module and pass them in `providers`.
            if p.for_each.is_some() {
                bail!(
                    "{path}: provider \"{}\": `for_each` in a module's own provider block is \
                     not supported; declare the provider instances in the root module and pass \
                     each one to the module in its call's `providers`",
                    p.name
                );
            }
            let key = match &p.alias {
                Some(a) => format!("{}.{a}", p.name),
                None => p.name.clone(),
            };
            if m.providers.contains_key(&key) {
                // An empty block stands for the configuration passed in.
                if !p.config.is_empty() {
                    bail!(
                        "{path}: Cannot override provider configuration: the configuration of \
                         {path} has its own local configuration for {key}, and so it cannot \
                         accept an overridden configuration provided by {caller_text}"
                    );
                }
                continue;
            }
            let source = table.source(&p.name);
            // As tfstate writes it (`tfstate_provider`): the full provider address.
            let mut instance = format!("{path}.provider[\"{}\"]", provider_fqn(&source));
            if let Some(a) = &p.alias {
                instance.push_str(&format!(".{a}"));
            }
            table
                .configs
                .insert((provider_fqn(&source), p.alias.clone()), instance);
        }
        let mut passed: Vec<(&String, &String)> = m.providers.iter().collect();
        passed.sort();
        for (in_child, in_parent) in passed {
            let (cn, ca) = split_alias(in_child);
            let (in_parent, parent_key) = split_provider_key(in_parent);
            let (pn, pa) = split_alias(in_parent);
            let (cf, pf) = (
                provider_fqn(&table.source(cn)),
                provider_fqn(&parent.source(pn)),
            );
            if cf != pf {
                bail!(
                    "{path}: Provider type mismatch: the local name \"{in_parent}\" in \
                     {caller_text} represents provider \"{pf}\", but \"{in_child}\" in {path} \
                     represents \"{cf}\""
                );
            }
            let Some(instance) = parent.configs.get(&(pf.clone(), pa.map(String::from))) else {
                let mut missing = format!("provider[\"{pf}\"]");
                if let Some(a) = pa {
                    missing.push_str(&format!(".{a}"));
                }
                bail!("{path}: missing provider {}", absolute(caller, &missing));
            };
            let from = (pf.clone(), pa.map(String::from));
            let to = (cf, ca.map(String::from));
            match (parent.instanced.contains(&from), parent_key) {
                (true, Some(key)) => {
                    table
                        .keyed
                        .insert(to.clone(), (path.to_string(), key.to_string()));
                }
                (true, None) => bail!("{path}: Invalid module provider configuration: {NO_KEY}"),
                (false, Some(_)) if pa.is_none() => bail!("{path}: {NOT_AN_ALIAS}"),
                (false, Some(_)) => bail!(
                    "{path}: Invalid module provider configuration: {}",
                    not_for_each(pn, pa)
                ),
                (false, None) => {
                    if let Some(k) = parent.keyed.get(&from) {
                        table.keyed.insert(to.clone(), k.clone());
                    }
                }
            }
            table.configs.insert(to, instance.clone());
        }
        let required = child.terraform_settings.as_ref();
        for (name, req) in required.iter().flat_map(|tf| &tf.required_providers) {
            for alias in &req.configuration_aliases {
                let a = split_alias(alias).1.unwrap_or(alias);
                // Passed, or configured by a non-empty block (an empty one only stands for a
                // passed configuration), as `validateProviderConfigs` counts them.
                let passed = m.providers.contains_key(&format!("{name}.{a}"));
                let configured = child.providers.iter().any(|p| {
                    p.name == *name && p.alias.as_deref() == Some(a) && !p.config.is_empty()
                });
                if !passed && !configured {
                    bail!(
                        "{path}: Missing required provider configuration: the child module \
                         requires an additional configuration for provider {}, with the local \
                         name \"{name}.{a}\"; add an entry for {name}.{a} in the \"providers\" \
                         meta-argument in the module block",
                        req.source
                    );
                }
            }
        }
        Ok(table)
    }

    /// The provider instance the resource or data source `r` of the module `module` (an
    /// instance path or not) uses; for one instance of a `for_each` configuration, that
    /// configuration (see [`Self::resolve_keyed`]).
    pub fn resolve(&self, module: &str, r: &ResourceConfig) -> Result<String> {
        self.resolve_keyed(module, r).map(|(instance, _)| instance)
    }

    /// [`Self::resolve`], with the instance key a call passed the configuration with: the
    /// module path of the call's child and the key's expression text.
    pub fn resolve_keyed(
        &self,
        module: &str,
        r: &ResourceConfig,
    ) -> Result<(String, Option<(String, String)>)> {
        let path = config_path(module);
        let Some(mut table) = self.by_path.get(&path) else {
            bail!("{module}: not in the configuration");
        };
        let (name, alias) = match &r.provider_ref {
            Some(p) => split_alias(split_provider_key(p).0),
            None => (provider_local_name(r), None),
        };
        let source = table.source(name);
        let key = (provider_fqn(&source), alias.map(String::from));
        loop {
            if let Some(instance) = table.configs.get(&key) {
                return Ok((instance.clone(), table.keyed.get(&key).cloned()));
            }
            if let Some(a) = alias {
                bail!(
                    "Provider configuration not present: {name}.{a} is neither configured in \
                     {path} nor passed to it in its call's `providers`"
                );
            }
            match &table.parent {
                Some(p) => table = &self.by_path[p],
                // The root's implied default configuration.
                None => return Ok((source, None)),
            }
        }
    }
}

/// OpenTofu's refusal of a reference without an instance key to a `for_each` configuration.
const NO_KEY: &str = "A reference to a provider configuration which uses for_each requires an \
     instance key. Passing a collection of provider instances into a child module is not \
     allowed.";

/// OpenTofu's refusal of an instance key on a provider name without an alias (`aws["x"]`).
const NOT_AN_ALIAS: &str = "Invalid provider configuration reference: Provider name must \
     either stand alone or be followed by a period and then a configuration alias.";

/// OpenTofu's refusal of a reference with an instance key to an aliased configuration
/// without `for_each`.
fn not_for_each(name: &str, alias: Option<&str>) -> String {
    format!(
        "This module doesn't declare a provider \"{name}\" block with alias = \"{}\", which is required for use with for_each.",
        alias.unwrap_or_default()
    )
}

/// OpenTofu's refusals of a `provider` argument of the module `ws` (whose table is `table`)
/// naming a `for_each` configuration without an instance key, or one without `for_each` with
/// a key.
fn refuse_provider_selections(table: &ProviderTable, ws: &WorkspaceConfig) -> Result<()> {
    let all = (ws.resources.iter().map(|r| ("", r)))
        .chain(ws.data_sources.iter().map(|r| ("data.", r)))
        .chain(ws.ephemerals.iter().map(|r| ("ephemeral.", r)));
    for (mode, r) in all {
        let Some(reference) = r.provider_ref.as_deref() else {
            continue;
        };
        let (config, key) = split_provider_key(reference);
        let (name, alias) = split_alias(config);
        let instanced = (table.instanced)
            .contains(&(provider_fqn(&table.source(name)), alias.map(String::from)));
        let at = format!("{mode}{}.{}", r.resource_type, r.name);
        match (instanced, key) {
            (true, None) => bail!("{at}: Invalid resource provider configuration: {NO_KEY}"),
            (false, Some(_)) if alias.is_none() => bail!("{at}: {NOT_AN_ALIAS}"),
            (false, Some(_)) => bail!(
                "{at}: Invalid resource provider configuration: {}",
                not_for_each(name, alias)
            ),
            _ => {}
        }
    }
    Ok(())
}

/// Whether `ws` or a module it calls has a non-empty `provider` block.
fn has_provider_blocks(ws: &WorkspaceConfig) -> bool {
    ws.providers.iter().any(|p| !p.config.is_empty())
        || ws
            .modules
            .iter()
            .filter_map(|m| m.child.as_deref())
            .any(has_provider_blocks)
}

/// Get a topological ordering of the graph (dependencies before dependents).
pub fn topological_order(graph: &ResourceGraph) -> Result<Vec<NodeIndex>> {
    petgraph::algo::toposort(graph, None).map_err(|cycle| {
        anyhow::anyhow!(
            "Cycle detected involving {:?}",
            graph[cycle.node_id()].address()
        )
    })
}

/// Get the reverse topological ordering (for destroy operations).
pub fn reverse_topological_order(graph: &ResourceGraph) -> Result<Vec<NodeIndex>> {
    let mut order = topological_order(graph)?;
    order.reverse();
    Ok(order)
}

/// Escape text for a double-quoted DOT string: instance keys like
/// `module.a["x"]` carry quotes, and a backslash would start a DOT escape.
pub fn dot_escape(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Generate DOT representation of the resource graph.
pub fn to_dot(graph: &ResourceGraph) -> String {
    let mut dot = String::from("digraph resources {\n");
    dot.push_str("  rankdir=TB;\n");
    dot.push_str("  node [shape=box, style=filled];\n\n");

    for idx in graph.node_indices() {
        let node = &graph[idx];
        let (label, color) = match node {
            DagNode::Resource {
                address,
                resource_type,
                ..
            } => (
                format!("{}\\n{}", dot_escape(address), dot_escape(resource_type)),
                "#a8d8a8",
            ),
            DagNode::DataSource {
                address,
                resource_type,
                ..
            } => (
                format!("{}\\n{}", dot_escape(address), dot_escape(resource_type)),
                "#a8c8d8",
            ),
            DagNode::Output { name, .. } => (format!("output.{}", dot_escape(name)), "#d8d8a8"),
            // Not shown, nor its edges: it orders, as OpenTofu's resource node. (`graph` builds
            // no check or ephemeral node.)
            DagNode::Barrier { .. } | DagNode::Check { .. } | DagNode::Ephemeral { .. } => continue,
        };
        dot.push_str(&format!(
            "  n{} [label=\"{}\", fillcolor=\"{}\"];\n",
            idx.index(),
            label,
            color
        ));
    }

    dot.push('\n');

    for edge in graph.edge_indices() {
        if let Some((from, to)) = graph.edge_endpoints(edge) {
            if graph[from].is_barrier() || graph[to].is_barrier() {
                continue;
            }
            let style = match &graph[edge] {
                DependencyEdge::Explicit
                | DependencyEdge::DependsOnAncestors
                | DependencyEdge::DependsOnInstance => "solid",
                DependencyEdge::Ordering => "dotted",
                DependencyEdge::Implicit => "dashed",
                DependencyEdge::DataDependency => "dotted",
                DependencyEdge::ProviderDep => "bold",
            };
            dot.push_str(&format!(
                "  n{} -> n{} [style={}];\n",
                from.index(),
                to.index(),
                style
            ));
        }
    }

    dot.push_str("}\n");
    dot
}
