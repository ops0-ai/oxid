use std::collections::{HashMap, HashSet};

use anyhow::{bail, Context, Result};
use petgraph::graph::{DiGraph, NodeIndex};

use crate::config::types::{Expression, ResourceConfig, ResourceIndex, WorkspaceConfig};
use crate::executor::engine::{eval_expression, EvalContext, EvalScope};
use crate::executor::eval::mask_error;
use crate::executor::unknown::contains_unknown;

/// A node in the resource-level dependency graph.
#[derive(Debug, Clone)]
pub enum DagNode {
    Resource {
        address: String,
        base_address: String,
        resource_type: String,
        name: String,
        provider_source: String,
        config: ResourceConfig,
        index: Option<ResourceIndex>,
    },
    DataSource {
        address: String,
        base_address: String,
        resource_type: String,
        name: String,
        provider_source: String,
        config: ResourceConfig,
        index: Option<ResourceIndex>,
    },
    Output {
        name: String,
        module_path: String,
    },
}

impl DagNode {
    pub fn address(&self) -> &str {
        match self {
            DagNode::Resource { address, .. } => address,
            DagNode::DataSource { address, .. } => address,
            DagNode::Output { name, .. } => name,
        }
    }

    pub fn base_address(&self) -> &str {
        match self {
            DagNode::Resource { base_address, .. } => base_address,
            DagNode::DataSource { base_address, .. } => base_address,
            DagNode::Output { name, .. } => name,
        }
    }

    pub fn index(&self) -> Option<&ResourceIndex> {
        match self {
            DagNode::Resource { index, .. } => index.as_ref(),
            DagNode::DataSource { index, .. } => index.as_ref(),
            DagNode::Output { .. } => None,
        }
    }
}

/// The type of dependency between nodes.
#[derive(Debug, Clone)]
pub enum DependencyEdge {
    /// Explicitly declared via `depends_on`.
    Explicit,
    /// Inferred from expression references (e.g. `aws_vpc.main.id`).
    Implicit,
    /// Data source dependency (data sources run during planning).
    DataDependency,
    /// Provider dependency (provider must be configured first).
    ProviderDep,
}

/// A resource-level dependency graph.
pub type ResourceGraph = DiGraph<DagNode, DependencyEdge>;

/// Build a resource-level dependency graph from a WorkspaceConfig.
///
/// This replaces the module-level DAG with individual resource nodes,
/// enabling resource-level parallelism during plan and apply.
/// Resources with `count` or `for_each` are expanded into individual nodes.
pub fn build_resource_dag(
    workspace: &WorkspaceConfig,
    provider_map: &HashMap<String, String>,
    var_defaults: &HashMap<String, serde_json::Value>,
) -> Result<(ResourceGraph, HashMap<String, NodeIndex>)> {
    build_dag(workspace, provider_map, var_defaults, false)
}

/// [`build_resource_dag`] for a destroy, which a sensitive `for_each` does not block.
pub fn build_destroy_dag(
    workspace: &WorkspaceConfig,
    provider_map: &HashMap<String, String>,
    var_defaults: &HashMap<String, serde_json::Value>,
) -> Result<(ResourceGraph, HashMap<String, NodeIndex>)> {
    build_dag(workspace, provider_map, var_defaults, true)
}

fn build_dag(
    workspace: &WorkspaceConfig,
    provider_map: &HashMap<String, String>,
    var_defaults: &HashMap<String, serde_json::Value>,
    destroy: bool,
) -> Result<(ResourceGraph, HashMap<String, NodeIndex>)> {
    let mut graph = DiGraph::new();
    let mut node_map: HashMap<String, NodeIndex> = HashMap::new();
    // Maps base_address -> Vec<NodeIndex> for expanded resources
    let mut base_to_indices: HashMap<String, Vec<NodeIndex>> = HashMap::new();
    // Splats over resources without instances are known (empty), as in OpenTofu.
    let empty = statically_empty(workspace, var_defaults);
    // Before expanding, so a key made from a secret shows nowhere (`graph`, `import`, ...).
    if !destroy {
        crate::executor::marks::Marks::new(workspace, HashMap::new(), var_defaults, &empty)
            .refuse_sensitive_for_each()?;
    }
    let eval_ctx = EvalContext::plan_only(var_defaults.clone()).with_scope(std::sync::Arc::new(
        EvalScope::from_workspace(workspace).with_empty(&empty),
    ));

    // Add all resources as nodes (expanding count/for_each)
    for resource in &workspace.resources {
        let base_address = format!("{}.{}", resource.resource_type, resource.name);
        let provider_source = resolve_provider_source(resource, provider_map);

        if let Some(count) =
            evaluate_count(resource, &eval_ctx).map_err(|e| mask_error(e, &eval_ctx.secrets()))?
        {
            for i in 0..count {
                let address = format!("{}[{}]", base_address, i);
                let node = DagNode::Resource {
                    address: address.clone(),
                    base_address: base_address.clone(),
                    resource_type: resource.resource_type.clone(),
                    name: resource.name.clone(),
                    provider_source: provider_source.clone(),
                    config: resource.clone(),
                    index: Some(ResourceIndex::Count(i)),
                };
                let idx = graph.add_node(node);
                insert_node(&mut node_map, address, idx)?;
                base_to_indices
                    .entry(base_address.clone())
                    .or_default()
                    .push(idx);
            }
        } else if let Some(keys) = evaluate_for_each(resource, workspace, &eval_ctx)
            .map_err(|e| mask_error(e, &eval_ctx.secrets()))?
        {
            for (key, value) in &keys {
                let address = format!("{}[\"{}\"]", base_address, key);
                let value_json = serde_json::to_string(value).unwrap_or_default();
                let node = DagNode::Resource {
                    address: address.clone(),
                    base_address: base_address.clone(),
                    resource_type: resource.resource_type.clone(),
                    name: resource.name.clone(),
                    provider_source: provider_source.clone(),
                    config: resource.clone(),
                    index: Some(ResourceIndex::ForEach(key.clone(), value_json)),
                };
                let idx = graph.add_node(node);
                insert_node(&mut node_map, address, idx)?;
                base_to_indices
                    .entry(base_address.clone())
                    .or_default()
                    .push(idx);
            }
        } else {
            let node = DagNode::Resource {
                address: base_address.clone(),
                base_address: base_address.clone(),
                resource_type: resource.resource_type.clone(),
                name: resource.name.clone(),
                provider_source: provider_source.clone(),
                config: resource.clone(),
                index: None,
            };
            let idx = graph.add_node(node);
            insert_node(&mut node_map, base_address.clone(), idx)?;
            base_to_indices
                .entry(base_address.clone())
                .or_default()
                .push(idx);
        }
    }

    // Add all data sources as nodes (expanding count/for_each)
    for data_source in &workspace.data_sources {
        let base_address = format!("data.{}.{}", data_source.resource_type, data_source.name);
        let provider_source = resolve_provider_source(data_source, provider_map);
        if data_source.count.is_some() || data_source.for_each.is_some() {
            bail!(
                "{}: count / for_each on data sources is not supported yet",
                base_address
            );
        }

        let node = DagNode::DataSource {
            address: base_address.clone(),
            base_address: base_address.clone(),
            resource_type: data_source.resource_type.clone(),
            name: data_source.name.clone(),
            provider_source,
            config: data_source.clone(),
            index: None,
        };
        let idx = graph.add_node(node);
        insert_node(&mut node_map, base_address.clone(), idx)?;
        base_to_indices
            .entry(base_address.clone())
            .or_default()
            .push(idx);
    }

    // Add output nodes
    for output in &workspace.outputs {
        let node = DagNode::Output {
            name: output.name.clone(),
            module_path: String::new(),
        };
        let idx = graph.add_node(node);
        insert_node(&mut node_map, format!("output.{}", output.name), idx)?;
    }

    // `depends_on` must name declared resources or data sources (`count = 0` ones included)
    let declared: std::collections::HashSet<String> = workspace
        .resources
        .iter()
        .map(|r| format!("{}.{}", r.resource_type, r.name))
        .chain(
            workspace
                .data_sources
                .iter()
                .map(|d| format!("data.{}.{}", d.resource_type, d.name)),
        )
        .collect();
    let check_dep = |owner: &str, dep: &str| -> Result<()> {
        // A resource or data source, or one instance of it with a literal key; nothing after.
        let Some(address) = crate::config::address::Address::parse(dep)
            .ok()
            .filter(|a| a.module.is_empty())
        else {
            bail!(
                "{owner}: depends_on entry `{dep}` must name a resource or data source, or one \
                 instance of it with a literal key (no attributes)"
            );
        };
        if !declared.contains(&address.base()) {
            bail!(
                "{}: depends_on refers to `{}`, which is not declared in the configuration",
                owner,
                dep
            );
        }
        Ok(())
    };

    // Add explicit and implicit dependencies
    for resource in workspace
        .resources
        .iter()
        .chain(workspace.data_sources.iter())
    {
        let is_data = workspace
            .data_sources
            .iter()
            .any(|d| d.resource_type == resource.resource_type && d.name == resource.name);
        let base_address = if is_data {
            format!("data.{}.{}", resource.resource_type, resource.name)
        } else {
            format!("{}.{}", resource.resource_type, resource.name)
        };

        // Get all node indices for this resource (may be multiple if count/for_each expanded)
        let to_indices: Vec<NodeIndex> = base_to_indices
            .get(&base_address)
            .cloned()
            .unwrap_or_default();

        if to_indices.is_empty() {
            continue;
        }

        // Explicit depends_on
        for dep in &resource.depends_on {
            check_dep(&base_address, dep)?;
            let from_indices = resolve_dep_indices(dep, &node_map, &base_to_indices);
            for &from_idx in &from_indices {
                for &to_idx in &to_indices {
                    if from_idx != to_idx {
                        graph.add_edge(from_idx, to_idx, DependencyEdge::Explicit);
                    }
                }
            }
        }

        // Implicit dependencies from expressions (including through locals)
        let mut refs = extract_references_from_attributes(&resource.attributes);
        for expr in resource.count.iter().chain(resource.for_each.iter()) {
            refs.extend(extract_references_from_expression(expr));
        }
        let mut refs = resolve_through_locals(refs, &workspace.locals);
        refs.sort_unstable();
        refs.dedup();
        for ref_address in &refs {
            for &to_idx in &to_indices {
                let at = graph[to_idx].index().cloned();
                // A reference to its own resource links every instance (a cycle, as for
                // destroy), never one sibling.
                let own = ref_address.split('[').next() == Some(base_address.as_str());
                let from_indices = resolve_ref_indices(
                    ref_address,
                    at.as_ref(),
                    !destroy && !own,
                    &node_map,
                    &base_to_indices,
                );
                for from_idx in from_indices {
                    if from_idx != to_idx {
                        graph.add_edge(from_idx, to_idx, DependencyEdge::Implicit);
                    }
                }
            }
        }
    }

    // Add output dependencies
    for output in &workspace.outputs {
        let output_address = format!("output.{}", output.name);
        if let Some(&to_idx) = node_map.get(&output_address) {
            for dep in &output.depends_on {
                check_dep(&output_address, dep)?;
                let from_indices = resolve_dep_indices(dep, &node_map, &base_to_indices);
                for &from_idx in &from_indices {
                    graph.add_edge(from_idx, to_idx, DependencyEdge::Explicit);
                }
            }

            // Preconditions are checked with the value, so what they reference comes first.
            let refs = resolve_through_locals(
                std::iter::once(&output.value)
                    .chain(output.preconditions.iter().map(|p| &p.condition))
                    .flat_map(extract_references_from_expression)
                    .collect(),
                &workspace.locals,
            );
            for ref_address in &refs {
                let from_indices =
                    resolve_ref_indices(ref_address, None, !destroy, &node_map, &base_to_indices);
                for from_idx in from_indices {
                    graph.add_edge(from_idx, to_idx, DependencyEdge::Implicit);
                }
            }
        }
    }

    // Verify no cycles
    if petgraph::algo::is_cyclic_directed(&graph) {
        bail!("Circular dependency detected in resource graph");
    }
    propagate_create_before_destroy(&mut graph);

    Ok((graph, node_map))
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

/// Resolve a dependency address to node indices. Tries exact match first, then base_address.
fn resolve_dep_indices(
    dep: &str,
    node_map: &HashMap<String, NodeIndex>,
    base_to_indices: &HashMap<String, Vec<NodeIndex>>,
) -> Vec<NodeIndex> {
    // Exact match (e.g. "aws_vpc.main" or "aws_instance.main[0]")
    if let Some(&idx) = node_map.get(dep) {
        return vec![idx];
    }
    // Base address match (e.g. "aws_instance.main" resolves to all expanded instances)
    if let Some(indices) = base_to_indices.get(dep) {
        return indices.clone();
    }
    // An instance that is not configured (`x[0]` of a resource without `count`): wait for the
    // whole resource rather than for nothing.
    if let Some((base, _)) = dep.split_once('[') {
        return resolve_dep_indices(base, node_map, base_to_indices);
    }
    vec![]
}

/// The nodes an expression reference (`aws_vpc.main`, or `aws_instance.web[<index>]` as
/// [`collect_references`] gives it) needs, for the instance `at` of the referring resource.
/// With `exact`, an index known before planning (a literal, `count.index`, `each.key`,
/// `each.value`) that names a configured instance links that instance only, as evaluation
/// reads only it; any other index links every instance.
fn resolve_ref_indices(
    reference: &str,
    at: Option<&ResourceIndex>,
    exact: bool,
    node_map: &HashMap<String, NodeIndex>,
    base_to_indices: &HashMap<String, Vec<NodeIndex>>,
) -> Vec<NodeIndex> {
    let Some((base, index)) = reference.strip_suffix(']').and_then(|r| r.split_once('[')) else {
        return resolve_dep_indices(reference, node_map, base_to_indices);
    };
    let instance = static_key(index, at)
        .filter(|_| exact)
        .and_then(|key| crate::executor::eval::instance_address(base, &key).ok())
        .and_then(|address| node_map.get(&address));
    match instance {
        Some(&idx) => vec![idx],
        None => resolve_dep_indices(base, node_map, base_to_indices),
    }
}

/// The instance key an index expression (the text between the brackets) evaluates to in
/// the instance `at`, when it is known before planning. Mirrors `eval_index`.
fn static_key(index: &str, at: Option<&ResourceIndex>) -> Option<serde_json::Value> {
    use serde_json::Value as Json;
    match (index, at) {
        ("count.index", Some(ResourceIndex::Count(i))) => Some(Json::from(*i)),
        ("each.key", Some(ResourceIndex::ForEach(k, _))) => Some(Json::String(k.clone())),
        // As `EvalContext::with_index` sets `each.value`
        ("each.value", Some(ResourceIndex::ForEach(k, v))) => {
            Some(serde_json::from_str(v).unwrap_or_else(|_| Json::String(k.clone())))
        }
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
    var_defaults: &HashMap<String, serde_json::Value>,
) -> HashSet<String> {
    let mut empty = HashSet::new();
    loop {
        let ctx = EvalContext::plan_only(var_defaults.clone()).with_scope(std::sync::Arc::new(
            EvalScope::from_workspace(workspace).with_empty(&empty),
        ));
        let before = empty.len();
        for r in &workspace.resources {
            let base = format!("{}.{}", r.resource_type, r.name);
            let is_empty = match (&r.count, &r.for_each) {
                _ if empty.contains(&base) => continue,
                (Some(_), _) => matches!(evaluate_count(r, &ctx), Ok(Some(0))),
                (_, Some(_)) => evaluate_for_each(r, workspace, &ctx)
                    .is_ok_and(|k| k.is_some_and(|k| k.is_empty())),
                _ => false,
            };
            if is_empty {
                empty.insert(base);
            }
        }
        if empty.len() == before {
            return empty;
        }
    }
}

/// Evaluate the count expression and return the count, or None if no count is set.
fn evaluate_count(resource: &ResourceConfig, ctx: &EvalContext) -> Result<Option<usize>> {
    let Some(ref count_expr) = resource.count else {
        return Ok(None);
    };
    let addr = format!("{}.{}", resource.resource_type, resource.name);
    let val = eval_expression(count_expr, ctx).with_context(|| format!("{}: in `count`", addr))?;
    if contains_unknown(&val) {
        bail!(
            "{}: `count` depends on values that are not known until apply",
            addr
        );
    }
    // OpenTofu's messages, which never show the value (it may be sensitive).
    let have = match &val {
        serde_json::Value::Null => bail!(
            "{addr}: Invalid count argument: The given \"count\" argument value is null. An \
             integer is required."
        ),
        serde_json::Value::Bool(_) => Some("bool"),
        serde_json::Value::Array(_) => Some("tuple"),
        serde_json::Value::Object(_) => Some("object"),
        _ => None,
    };
    if let Some(have) = have {
        bail!(
            "{addr}: Incorrect value type: Invalid expression value: number required, but have \
             {have}."
        );
    }
    let n = count_number(&val).with_context(|| {
        format!("{addr}: Incorrect value type: Invalid expression value: a number is required.")
    })?;
    // A whole number in Go's int range.
    const RANGE: f64 = 9_223_372_036_854_775_808.0;
    let whole = n.as_i64().or_else(|| {
        n.as_f64()
            .filter(|f| f.fract() == 0.0 && (-RANGE..RANGE).contains(f))
            .map(|f| f as i64)
    });
    match whole {
        None => bail!(
            "{addr}: Invalid count argument: The given \"count\" argument value is unsuitable: \
             value must be a whole number, between -9223372036854775808 and \
             9223372036854775807."
        ),
        Some(i) if i < 0 => bail!(
            "{addr}: Invalid count argument: The given \"count\" argument value is unsuitable: \
             must be greater than or equal to zero."
        ),
        Some(i) => Ok(Some(i as usize)),
    }
}

/// A `count` value as a number. As in Terraform, a numeric string converts (an untyped
/// variable set by `TF_VAR_n=2` is the string "2").
pub fn count_number(val: &serde_json::Value) -> Option<serde_json::Number> {
    match val {
        serde_json::Value::Number(n) => Some(n.clone()),
        serde_json::Value::String(s) => s.parse().ok(),
        _ => None,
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

/// Evaluate the for_each expression and return key-value pairs, or None if not set.
fn evaluate_for_each(
    resource: &ResourceConfig,
    workspace: &WorkspaceConfig,
    ctx: &EvalContext,
) -> Result<Option<Vec<(String, serde_json::Value)>>> {
    let Some(ref for_each_expr) = resource.for_each else {
        return Ok(None);
    };
    let addr = format!("{}.{}", resource.resource_type, resource.name);
    let val =
        eval_expression(for_each_expr, ctx).with_context(|| format!("{}: in `for_each`", addr))?;
    if contains_unknown(&val) {
        bail!(
            "{}: `for_each` depends on values that are not known until apply",
            addr
        );
    }
    match val {
        serde_json::Value::Object(map) => Ok(Some(map.into_iter().collect())),
        // Lists and sets both evaluate to arrays: only a set (unique keys) is accepted.
        serde_json::Value::Array(_) if !is_set_expr(for_each_expr, workspace, ctx) => bail!(
            "{}: Invalid for_each argument: The given \"for_each\" argument value is \
             unsuitable: the \"for_each\" argument must be a map, or set of strings, and you \
             have provided a value of type {}. Use toset(...) to make a set of strings.",
            addr,
            match for_each_expr {
                Expression::Reference(p) if p.len() == 2 && p[0] == "var" => workspace
                    .variables
                    .iter()
                    .find(|v| v.name == p[1])
                    .and_then(|v| v.var_type.clone())
                    .unwrap_or_else(|| "tuple".into()),
                _ => "tuple".into(),
            }
        ),
        serde_json::Value::Array(arr) => arr
            .into_iter()
            .map(|v| match &v {
                serde_json::Value::String(s) => Ok((s.clone(), v.clone())),
                serde_json::Value::Null => bail!(
                    "{addr}: Invalid for_each argument: The given \"for_each\" argument value \
                     is unsuitable: \"for_each\" sets must not contain null values."
                ),
                _ => bail!("{}: for_each over a set needs string elements", addr),
            })
            .collect::<Result<Vec<_>>>()
            // A list branch unified with a set (`c ? toset(l) : ["a", "a"]`) is a set too.
            .map(|mut keys| {
                let mut seen = HashSet::new();
                keys.retain(|(k, _)| seen.insert(k.clone()));
                Some(keys)
            }),
        serde_json::Value::Null => bail!(
            "{addr}: Invalid for_each argument: The given \"for_each\" argument value is \
             unsuitable: the given \"for_each\" argument value is null."
        ),
        other => bail!(
            "{addr}: Invalid for_each argument: The given \"for_each\" argument value is \
             unsuitable: the \"for_each\" argument must be a map, or set of strings, and you \
             have provided a value of type {}.",
            match other {
                serde_json::Value::Bool(_) => "bool",
                serde_json::Value::Number(_) => "number",
                _ => "string",
            }
        ),
    }
}

/// Whether a `for_each` expression whose value is an array is a set rather than a list or
/// tuple. Values carry no type, so this reads the expression: `toset(...)` and the other set
/// functions, a `set(...)`-typed variable, or a local made of those. As in Terraform, a
/// conditional or `coalesce` with any set branch unifies to a set (`c ? toset(l) : []`), while
/// `try` has the type of its first argument that evaluates without error.
/// Attributes and elements of other values (resources, nested variable attributes) are given
/// the benefit of the doubt; `build_dag` still refuses a duplicate instance address.
fn is_set_expr(expr: &Expression, workspace: &WorkspaceConfig, ctx: &EvalContext) -> bool {
    let is_set = |e: &Expression| is_set_expr(e, workspace, ctx);
    match expr {
        Expression::FunctionCall { name, args, .. } => match name.as_str() {
            "toset" | "setunion" | "setintersection" | "setsubtract" | "setproduct" => true,
            "try" => args
                .iter()
                .find(|a| eval_expression(a, ctx).is_ok())
                .is_some_and(is_set),
            "coalesce" => args.iter().any(is_set),
            _ => false,
        },
        Expression::Reference(p) if p.len() == 2 && p[0] == "var" => {
            workspace.variables.iter().any(|v| {
                v.name == p[1]
                    && v.var_type
                        .as_deref()
                        .is_some_and(|t| t.trim_start().starts_with("set"))
            })
        }
        Expression::Reference(p) if p.len() == 2 && p[0] == "local" => {
            workspace.locals.get(&p[1]).is_some_and(is_set)
        }
        Expression::Reference(_) | Expression::GetAttr { .. } | Expression::Index { .. } => true,
        Expression::Conditional {
            true_val,
            false_val,
            ..
        } => is_set(true_val) || is_set(false_val),
        _ => false,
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
                    "var" | "each" | "count" | "path" | "terraform" | "self" => {}
                    "local" => refs.push(format!("local.{}", parts[1])),
                    "data" if parts.len() >= 3 => {
                        refs.push(format!("data.{}.{}", parts[1], parts[2]));
                    }
                    "module" if parts.len() >= 2 => {
                        // Module references are tracked but don't resolve to
                        // individual resource addresses (modules are opaque).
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
                    if let Some(i) = r.find('[') {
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
            for (_, v) in entries {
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
        "var",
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
        Some(ref provider_ref) => provider_ref.split('.').next().unwrap_or(provider_ref),
        None => resource
            .resource_type
            .split('_')
            .next()
            .unwrap_or(&resource.resource_type),
    }
}

/// The provider instance a resource uses: its source, plus `.alias` for `provider = aws.west`
/// (see [`crate::provider::manager::instance_source`]).
pub fn resolve_provider_source(
    resource: &ResourceConfig,
    provider_map: &HashMap<String, String>,
) -> String {
    if let Some(ref provider_ref) = resource.provider_ref {
        let (base, alias) = match provider_ref.split_once('.') {
            Some((base, alias)) => (base, Some(alias)),
            None => (provider_ref.as_str(), None),
        };
        let source = provider_map
            .get(base)
            .cloned()
            .unwrap_or_else(|| format!("hashicorp/{}", base));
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
            .unwrap_or_else(|| format!("hashicorp/{}", prefix))
    }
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
            } => (format!("{}\\n{}", address, resource_type), "#a8d8a8"),
            DagNode::DataSource {
                address,
                resource_type,
                ..
            } => (format!("{}\\n{}", address, resource_type), "#a8c8d8"),
            DagNode::Output { name, .. } => (format!("output.{}", name), "#d8d8a8"),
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
            let style = match &graph[edge] {
                DependencyEdge::Explicit => "solid",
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
