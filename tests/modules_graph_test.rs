//! The graph of a configuration tree (design 0002, track T5): module calls expanded by their
//! `count` / `for_each`, data source `count` / `for_each`, expansions that wait for data
//! sources, edges through module inputs and outputs and `depends_on`, and provider
//! configurations passed to and inherited by modules.
//!
//! Each edge was checked against `tofu graph -type=plan` (OpenTofu 1.11.5) on the same
//! configuration. OpenTofu's graph has one node per configured object, oxid's one per
//! instance, so where OpenTofu links a whole module (`module.c[count.index].o` waits for
//! `module.c (close)`), oxid links the instance's output only, as evaluation reads only it.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use oxid::config::loader::load_workspace;
use oxid::config::types::WorkspaceConfig;
use oxid::cty::Value;
use oxid::dag::resource_graph::{build_graph, BuiltGraph, DagNode, Expansion};
use oxid::executor::engine::{build_provider_map, build_variable_defaults};

/// A configuration directory with `files`, loaded as a tree.
fn tree(files: &[(&str, &str)]) -> (tempfile::TempDir, WorkspaceConfig) {
    let dir = tempfile::tempdir().unwrap();
    for (name, src) in files {
        let p = dir.path().join(name);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, src).unwrap();
    }
    let ws = load_workspace(dir.path()).unwrap();
    (dir, ws)
}

fn build(ws: &WorkspaceConfig, expansion: Expansion<'_>) -> anyhow::Result<BuiltGraph> {
    let vars = build_variable_defaults(ws).unwrap();
    build_graph(ws, &build_provider_map(ws), &vars, expansion, false)
}

fn graph(files: &[(&str, &str)]) -> BuiltGraph {
    let (_dir, ws) = tree(files);
    build(&ws, Expansion::Data(&HashMap::new())).unwrap()
}

fn err(files: &[(&str, &str)]) -> String {
    let (_dir, ws) = tree(files);
    match build(&ws, Expansion::Data(&HashMap::new())) {
        Ok(_) => panic!("expected an error"),
        Err(e) => format!("{e:#}"),
    }
}

fn addresses(g: &BuiltGraph) -> Vec<String> {
    let mut a: Vec<String> = g.nodes.keys().cloned().collect();
    a.sort();
    a
}

/// The addresses `to` depends on, sorted (a fan-out barrier's as its instances).
fn deps(g: &BuiltGraph, to: &str) -> Vec<String> {
    let idx = *g.nodes.get(to).unwrap_or_else(|| panic!("no node {to}"));
    let mut d: Vec<String> = oxid::dag::resource_graph::edges_in(&g.graph, idx)
        .into_iter()
        .map(|(i, _)| g.graph[i].address().to_string())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    d.sort();
    d
}

fn provider_of(g: &BuiltGraph, address: &str) -> String {
    match &g.graph[g.nodes[address]] {
        DagNode::Resource {
            provider_source, ..
        }
        | DagNode::DataSource {
            provider_source, ..
        } => provider_source.clone(),
        _ => panic!("not a resource"),
    }
}

// ─── Expansion ──────────────────────────────────────────────────────────────

#[test]
fn test_nested_count_and_for_each_modules_expand_per_instance() {
    let g = graph(&[
        (
            "main.tf",
            r#"module "a" {
  source = "./a"
  count  = 2
  n      = count.index
}"#,
        ),
        (
            "a/main.tf",
            r#"variable "n" {}
module "b" {
  source   = "../b"
  for_each = toset(["x", "y"])
  tag      = "${var.n}-${each.key}"
}"#,
        ),
        (
            "b/main.tf",
            r#"variable "tag" {}
resource "null_resource" "r" {
  count    = 1
  triggers = { t = var.tag }
}
data "null_data_source" "d" {
  for_each = toset([var.tag])
  inputs   = {}
}"#,
        ),
    ]);
    let mut want = Vec::new();
    for i in 0..2 {
        for k in ["x", "y"] {
            want.push(format!(
                "module.a[{i}].module.b[\"{k}\"].data.null_data_source.d[\"{i}-{k}\"]"
            ));
            want.push(format!(
                "module.a[{i}].module.b[\"{k}\"].null_resource.r[0]"
            ));
        }
    }
    want.sort();
    assert_eq!(addresses(&g), want);
    let node = &g.graph[g.nodes["module.a[1].module.b[\"y\"].null_resource.r[0]"]];
    assert_eq!(node.module(), "module.a[1].module.b[\"y\"]");
    assert_eq!(
        node.base_address(),
        "module.a[1].module.b[\"y\"].null_resource.r"
    );
    assert!(g.scopes.contains_key("module.a[1].module.b[\"y\"]"));
    assert!(g.pending.is_empty());
}

#[test]
fn test_module_for_each_with_known_keys_and_unknown_values_expands() {
    // `tofu plan` plans both instances; their `each.value` is unknown until apply.
    let g = graph(&[
        (
            "main.tf",
            r#"resource "random_pet" "p" {}
module "m" {
  source   = "./m"
  for_each = { a = random_pet.p.id, b = random_pet.p.id }
  v        = each.value
}
resource "null_resource" "fe" {
  for_each = { a = random_pet.p.id }
}"#,
        ),
        (
            "m/main.tf",
            r#"variable "v" {}
resource "null_resource" "r" { triggers = { v = var.v } }"#,
        ),
    ]);
    assert_eq!(
        deps(&g, "module.m[\"b\"].null_resource.r"),
        ["random_pet.p"],
        "through the argument and the call's for_each"
    );
    assert!(g.nodes.contains_key("null_resource.fe[\"a\"]"));
    // A set's elements are its keys: unknown ones are refused once `random_pet.p` is planned
    // (design 0005).
    let (_dir, ws) = tree(&[(
        "main.tf",
        r#"resource "random_pet" "p" {}
resource "null_resource" "s" { for_each = toset([random_pet.p.id]) }"#,
    )]);
    let planned = HashMap::from([(
        "random_pet.p".to_string(),
        Value::object(
            [("id".to_string(), Value::unknown(oxid::cty::Type::String))]
                .into_iter()
                .collect(),
        ),
    )]);
    let e = match build(&ws, Expansion::Data(&planned)) {
        Ok(_) => panic!("expected an error"),
        Err(e) => format!("{e:#}"),
    };
    assert!(
        e.contains(
            "null_resource.s: Invalid for_each argument: the \"for_each\" set includes values \
             derived from resource attributes that cannot be determined until apply"
        ),
        "{e}"
    );
}

#[test]
fn test_data_source_count_and_for_each_at_the_root() {
    let g = graph(&[(
        "main.tf",
        r#"data "null_data_source" "c" {
  count  = 2
  inputs = { i = count.index }
}
data "null_data_source" "f" {
  for_each = { k = "v" }
  inputs   = { v = data.null_data_source.c[1].outputs.i, e = each.value }
}
resource "null_resource" "r" {
  triggers = { all = join(",", data.null_data_source.c[*].outputs.i) }
}"#,
    )]);
    assert_eq!(
        deps(&g, "data.null_data_source.f[\"k\"]"),
        ["data.null_data_source.c[1]"]
    );
    assert_eq!(
        deps(&g, "null_resource.r"),
        ["data.null_data_source.c[0]", "data.null_data_source.c[1]"]
    );
}

#[test]
fn test_an_expansion_that_reads_a_data_source_waits_for_it() {
    let files = [
        (
            "main.tf",
            r#"data "null_data_source" "zones" { inputs = { a = "x", b = "y" } }
locals { n = length(data.null_data_source.zones.outputs) }
resource "null_resource" "per_zone" { count = local.n }
module "m" {
  source = "./m"
  names  = keys(data.null_data_source.zones.outputs)
}
resource "null_resource" "known" {}"#,
        ),
        (
            "m/main.tf",
            r#"variable "names" {}
data "null_data_source" "each" {
  for_each = toset(var.names)
  inputs   = {}
}"#,
        ),
    ];
    let (_dir, ws) = tree(&files);

    // Nothing read yet: both wait for the data source, which is in the graph to be read.
    let g = build(&ws, Expansion::Data(&HashMap::new())).unwrap();
    let mut pending: Vec<(String, Vec<String>)> = g
        .pending
        .iter()
        .map(|p| (p.address.clone(), p.waits_for.clone()))
        .collect();
    pending.sort();
    assert_eq!(
        pending,
        [
            (
                "module.m.data.null_data_source.each".to_string(),
                vec!["data.null_data_source.zones".to_string()]
            ),
            (
                "null_resource.per_zone".to_string(),
                vec!["data.null_data_source.zones".to_string()]
            ),
        ]
    );
    assert!(g.nodes.contains_key("data.null_data_source.zones"));
    assert!(!g
        .nodes
        .keys()
        .any(|a| a.starts_with("null_resource.per_zone")));
    // The old entry point gives today's error.
    let vars = build_variable_defaults(&ws).unwrap();
    let e = oxid::dag::resource_graph::build_resource_dag(&ws, &build_provider_map(&ws), &vars)
        .map(|_| ())
        .unwrap_err();
    assert!(format!("{e:#}").contains("Invalid count argument"), "{e:#}");

    // Read: they expand.
    let outputs = Value::object(
        [("a", "x"), ("b", "y")]
            .into_iter()
            .map(|(k, v)| (k.to_string(), Value::string(v)))
            .collect(),
    );
    let read = HashMap::from([(
        "data.null_data_source.zones".to_string(),
        Value::object([("outputs".to_string(), outputs)].into_iter().collect()),
    )]);
    let g = build(&ws, Expansion::Data(&read)).unwrap();
    assert!(g.pending.is_empty());
    for a in [
        "null_resource.per_zone[0]",
        "null_resource.per_zone[1]",
        "module.m.data.null_data_source.each[\"a\"]",
        "module.m.data.null_data_source.each[\"b\"]",
    ] {
        assert!(g.nodes.contains_key(a), "{a}: {:?}", addresses(&g));
    }

    // From state: the instances stored rows hold under each address.
    let rows = [
        "null_resource.per_zone[0]".to_string(),
        "null_resource.per_zone[3]".to_string(),
        "null_resource.known".to_string(),
    ];
    let g = build(&ws, Expansion::State(&rows)).unwrap();
    assert!(g.pending.is_empty());
    let per_zone: Vec<String> = addresses(&g)
        .into_iter()
        .filter(|a| a.contains("per_zone") || a.contains("each"))
        .collect();
    assert_eq!(
        per_zone,
        ["null_resource.per_zone[0]", "null_resource.per_zone[3]"]
    );
}

/// Design 0005: an expansion that reads a managed resource waits for its planned value, as
/// `tofu plan` expands it; one still unknown then is refused with OpenTofu's message.
#[test]
fn test_an_expansion_waits_for_a_managed_resource_planned_value() {
    let files = [
        (
            "main.tf",
            r#"resource "random_pet" "p" {}
resource "null_resource" "r" { count = length(random_pet.p.keepers) }
module "m" {
  source = "./m"
  count  = length(random_pet.p.keepers)
}"#,
        ),
        ("m/main.tf", ""),
    ];
    let (_dir, ws) = tree(&files);
    let g = build(&ws, Expansion::Data(&HashMap::new())).unwrap();
    let mut waiting: Vec<(&str, Vec<String>)> = (g.pending.iter())
        .map(|p| (p.address.as_str(), p.waits_for.clone()))
        .collect();
    waiting.sort();
    assert_eq!(
        waiting,
        [
            ("module.m", vec!["random_pet.p".to_string()]),
            ("null_resource.r", vec!["random_pet.p".to_string()]),
        ]
    );
    // Planned with known keepers: both expand.
    let keepers = Value::object(
        [("a", "1"), ("b", "2")]
            .into_iter()
            .map(|(k, v)| (k.to_string(), Value::string(v)))
            .collect(),
    );
    let planned = HashMap::from([(
        "random_pet.p".to_string(),
        Value::object([("keepers".to_string(), keepers)].into_iter().collect()),
    )]);
    let g = build(&ws, Expansion::Data(&planned)).unwrap();
    assert!(g.pending.is_empty());
    for a in ["null_resource.r[1]", "module.m[1]"] {
        assert!(
            g.scopes.contains_key(a) || g.nodes.contains_key(a),
            "{a}: {:?}",
            addresses(&g)
        );
    }
    // Planned unknown: refused.
    let unknown = HashMap::from([(
        "random_pet.p".to_string(),
        Value::object(
            [(
                "keepers".to_string(),
                Value::unknown(oxid::cty::Type::Dynamic),
            )]
            .into_iter()
            .collect(),
        ),
    )]);
    let e = match build(&ws, Expansion::Data(&unknown)) {
        Ok(_) => panic!("expected an error"),
        Err(e) => format!("{e:#}"),
    };
    assert!(
        e.contains(
            "null_resource.r: Invalid count argument: the \"count\" value depends on resource \
             attributes that cannot be determined until apply"
        ) || e.contains("module.m: Invalid count or for_each argument"),
        "{e}"
    );
    // From state: the instances stored.
    let rows = ["null_resource.r[0]".to_string()];
    let g = build(&ws, Expansion::State(&rows)).unwrap();
    assert!(g.nodes.contains_key("null_resource.r[0]"));
    assert!(!g.nodes.contains_key("null_resource.r[1]"));
}

#[test]
fn test_a_module_call_waiting_for_a_data_source_expands_from_state() {
    let files = [
        (
            "main.tf",
            r#"data "null_data_source" "d" { inputs = { n = "2" } }
module "m" {
  source = "./m"
  count  = tonumber(data.null_data_source.d.outputs.n)
}"#,
        ),
        ("m/main.tf", r#"resource "null_resource" "r" {}"#),
    ];
    let (_dir, ws) = tree(&files);
    let g = build(&ws, Expansion::Data(&HashMap::new())).unwrap();
    assert_eq!(g.pending.len(), 1);
    assert_eq!(g.pending[0].address, "module.m");
    let rows = ["module.m[1].null_resource.r".to_string()];
    let g = build(&ws, Expansion::State(&rows)).unwrap();
    assert!(g.nodes.contains_key("module.m[1].null_resource.r"));
    assert!(!g.nodes.contains_key("module.m[0].null_resource.r"));
}

#[test]
fn test_each_value_not_known_in_the_graph_is_read_once_known() {
    let (_dir, ws) = tree(&[(
        "main.tf",
        r#"resource "random_pet" "p" {}
resource "null_resource" "fe" { for_each = { k = random_pet.p.id } }"#,
    )]);
    let g = build(&ws, Expansion::Data(&HashMap::new())).unwrap();
    let DagNode::Resource { config, index, .. } = &g.graph[g.nodes["null_resource.fe[\"k\"]"]]
    else {
        panic!("a resource");
    };
    let states = dashmap::DashMap::new();
    let pet = Value::object(
        [("id".to_string(), Value::string("bold-cat"))]
            .into_iter()
            .collect(),
    );
    states.insert("random_pet.p".to_string(), pet);
    let vars = build_variable_defaults(&ws).unwrap();
    let ctx = oxid::executor::engine::EvalContext::for_workspace(&ws, vars, states.into());
    let each = oxid::hcl::parser::parse_expression_str("each.value").unwrap();
    assert!(oxid::executor::unknown::is_unknown(
        &oxid::executor::engine::eval_expression(&each, &ctx.clone().with_index(index.as_ref()))
            .unwrap()
    ));
    let ctx = ctx.with_instance(config, index.as_ref());
    assert_eq!(
        oxid::executor::engine::eval_expression(&each, &ctx).unwrap(),
        serde_json::json!("bold-cat")
    );
}

// ─── Edges ──────────────────────────────────────────────────────────────────

/// Checked with `tofu graph -type=plan`: `module.c.var.in -> null_resource.src`,
/// `module.c.null_resource.a -> module.c.var.in` (not `b`), `module.c.output.o ->
/// module.c.null_resource.a`, `module.c.output.p -> module.c.null_resource.dep` (its
/// `depends_on`), `module.d (expand) -> null_resource.other` with every node of `module.d`
/// after it, `null_resource.after_d -> module.d (close)`.
const EDGES: &[(&str, &str)] = &[
    (
        "main.tf",
        r#"resource "null_resource" "src" {}
resource "null_resource" "other" {}
module "c" {
  source = "./c"
  count  = 2
  in     = "${null_resource.src.id}-${count.index}"
}
module "d" {
  source     = "./d"
  depends_on = [null_resource.other]
}
module "e" {
  source = "./c"
  in     = "z"
}
resource "null_resource" "reader" {
  count    = 2
  triggers = { o = module.c[count.index].o }
}
resource "null_resource" "lit" { triggers = { o = module.c[0].o } }
resource "null_resource" "plain" { triggers = { o = module.e.o } }
resource "null_resource" "via_p" { triggers = { p = module.e.p } }
resource "null_resource" "whole" { triggers = { all = jsonencode(module.e) } }
resource "null_resource" "after_d" { depends_on = [module.d] }
output "p" { value = module.c[0].p }"#,
    ),
    (
        "c/main.tf",
        r#"variable "in" {}
resource "null_resource" "a" { triggers = { v = var.in } }
resource "null_resource" "b" {}
resource "null_resource" "dep" {}
output "o" { value = null_resource.a.id }
output "p" {
  value      = "x"
  depends_on = [null_resource.dep]
}"#,
    ),
    (
        "d/main.tf",
        r#"resource "null_resource" "x" {}
data "null_data_source" "y" { inputs = {} }
module "inner" { source = "./inner" }"#,
    ),
    ("d/inner/main.tf", r#"resource "null_resource" "z" {}"#),
];

#[test]
fn test_edges_through_module_inputs_and_outputs() {
    let g = graph(EDGES);
    // An argument links what it reads to what reads the variable.
    assert_eq!(
        deps(&g, "module.c[1].null_resource.a"),
        ["null_resource.src"]
    );
    assert!(deps(&g, "module.c[1].null_resource.b").is_empty());
    // An output links exactly what it reads, per instance.
    for i in 0..2 {
        assert_eq!(
            deps(&g, &format!("null_resource.reader[{i}]")),
            [format!("module.c[{i}].null_resource.a")]
        );
    }
    assert_eq!(
        deps(&g, "null_resource.lit"),
        ["module.c[0].null_resource.a"]
    );
    assert_eq!(
        deps(&g, "null_resource.plain"),
        ["module.e.null_resource.a"]
    );
    // An output's `depends_on`.
    assert_eq!(
        deps(&g, "null_resource.via_p"),
        ["module.e.null_resource.dep"]
    );
    assert_eq!(deps(&g, "output.p"), ["module.c[0].null_resource.dep"]);
    // The whole module object is OpenTofu's `module.e (close)`: every node of the module.
    assert_eq!(
        deps(&g, "null_resource.whole"),
        [
            "module.e.null_resource.a",
            "module.e.null_resource.b",
            "module.e.null_resource.dep"
        ]
    );
}

#[test]
fn test_depends_on_a_module_and_on_a_module_call() {
    let g = graph(EDGES);
    // `depends_on` on the call: every node under it, nested modules too.
    for a in [
        "module.d.null_resource.x",
        "module.d.data.null_data_source.y",
        "module.d.module.inner.null_resource.z",
    ] {
        assert_eq!(deps(&g, a), ["null_resource.other"], "{a}");
    }
    // `depends_on = [module.d]`: every node under every instance, and what the call's own
    // `depends_on` names (`module.d (close)` waits for `module.d (expand)`).
    assert_eq!(
        deps(&g, "null_resource.after_d"),
        [
            "module.d.data.null_data_source.y",
            "module.d.module.inner.null_resource.z",
            "module.d.null_resource.x",
            "null_resource.other",
        ]
    );
    let e = err(&[(
        "main.tf",
        r#"resource "null_resource" "r" { depends_on = [module.nope] }"#,
    )]);
    assert!(e.contains("depends_on refers to `module.nope`"), "{e}");
}

/// The managed resources whose change defers a data source's read (`data_waits`), as
/// OpenTofu's `forcePlanReadData` takes them: a resource with all its instances, every
/// resource before what a `depends_on` on a module call reaches, only the resource a
/// `depends_on` on a resource names, nothing for a `depends_on` on a module instance, and
/// in a module only its own instance's resources.
#[test]
fn test_data_waits() {
    let g = graph(&[
        (
            "main.tf",
            r#"resource "null_resource" "root" {}
resource "null_resource" "mid" { triggers = { r = null_resource.root.id } }
resource "null_resource" "r" { count = 2 }
module "b" {
  source = "./b"
  count  = 0
  id     = null_resource.mid.id
}
module "c" {
  source = "./c"
  count  = 2
}
data "null_data_source" "on_module" { depends_on = [module.b] }
data "null_data_source" "on_resource" { depends_on = [null_resource.mid] }
data "null_data_source" "on_instance" { depends_on = [module.c[0]] }
data "null_data_source" "named" { inputs = { k = null_resource.r[0].id } }"#,
        ),
        (
            "b/main.tf",
            r#"variable "id" {}
resource "null_resource" "a" { triggers = { id = var.id } }"#,
        ),
        (
            "c/main.tf",
            r#"resource "null_resource" "z" {}
data "null_data_source" "dz" { inputs = { k = null_resource.z.id } }"#,
        ),
    ]);
    let waits = oxid::dag::resource_graph::data_waits(&g.graph);
    let of = |d: &str| {
        let mut w: Vec<String> = waits[&g.nodes[d]]
            .iter()
            .map(|&n| g.graph[n].address().to_string())
            .collect();
        w.sort();
        w
    };
    assert_eq!(
        of("data.null_data_source.on_module"),
        ["null_resource.mid", "null_resource.root"]
    );
    assert_eq!(
        of("data.null_data_source.on_resource"),
        ["null_resource.mid"]
    );
    assert!(of("data.null_data_source.on_instance").is_empty());
    assert_eq!(
        of("data.null_data_source.named"),
        ["null_resource.r[0]", "null_resource.r[1]"]
    );
    assert_eq!(
        of("module.c[1].data.null_data_source.dz"),
        ["module.c[1].null_resource.z"]
    );
}

/// Data sources that each name one instance of a resource wait for all of them (OpenTofu
/// counts the resource), and are ordered after them through one barrier of the resource,
/// with edges that grow with the instances, not their square, and none between data
/// sources. `oxid graph` does not show the barrier.
#[test]
fn test_data_waits_ordering_grows_linearly() {
    let g = graph(&[(
        "main.tf",
        r#"locals { keys = toset([for i in range(200) : tostring(i)]) }
resource "null_resource" "per" { for_each = local.keys }
data "null_data_source" "top" {
  for_each = local.keys
  inputs   = { r = null_resource.per[each.key].id }
}"#,
    )]);
    let waits = oxid::dag::resource_graph::data_waits(&g.graph);
    assert_eq!(
        waits[&g.nodes["data.null_data_source.top[\"7\"]"]].len(),
        200
    );
    let into_data = (g.graph.raw_edges().iter())
        .filter(|e| matches!(g.graph[e.target()], DagNode::DataSource { .. }))
        .count();
    assert!(into_data < 3 * 200, "{into_data} edges into data sources");
    // Every `per` instance comes before every `top` instance.
    let top = g.nodes["data.null_data_source.top[\"7\"]"];
    let per = g.nodes["null_resource.per[\"150\"]"];
    assert!(petgraph::algo::has_path_connecting(
        &g.graph, per, top, None
    ));
    let barriers: Vec<_> = (g.graph.node_weights())
        .filter(|n| n.is_barrier())
        .collect();
    assert_eq!(barriers.len(), 1);
    assert_eq!(barriers[0].address(), "(null_resource.per)");
    let data_to_data = (g.graph.raw_edges().iter()).any(|e| {
        matches!(g.graph[e.source()], DagNode::DataSource { .. })
            && matches!(g.graph[e.target()], DagNode::DataSource { .. })
    });
    assert!(!data_to_data);
    let dot = oxid::dag::resource_graph::to_dot(&g.graph);
    assert!(!dot.contains("(null_resource.per)"), "{dot}");
    assert_eq!(dot.matches(" -> ").count(), 200, "{dot}");
}

/// Data sources that reference resources and one another get exactly the edges their
/// references give (QA cold review 5): no barrier where every instance waited for is
/// before the data source already, no edge between data sources that do not reference each
/// other (which made this valid configuration a cycle, pulled `z` into a `-target` of
/// `consumer` and skipped unrelated data sources when one failed), and `oxid graph` as
/// before.
#[test]
fn test_data_sources_get_only_their_own_edges() {
    let g = graph(&[(
        "main.tf",
        r#"resource "null_resource" "a" {}
resource "null_resource" "b" {}
resource "null_resource" "z" {}
data "null_data_source" "a1" {
  inputs = { r = null_resource.a.id, x = data.null_data_source.d7.outputs["r"] }
}
data "null_data_source" "b3" {
  inputs = { r = null_resource.b.id, x = data.null_data_source.c5.outputs["r"] }
}
data "null_data_source" "c5" { inputs = { r = null_resource.a.id } }
data "null_data_source" "d7" { inputs = { r = null_resource.b.id } }
data "null_data_source" "d0" { inputs = { r = null_resource.z.id } }
data "null_data_source" "d1" {
  inputs = { r = null_resource.a.id, x = data.null_data_source.d0.outputs["r"] }
}
data "null_data_source" "d5" { inputs = { r = null_resource.a.id } }
resource "null_resource" "consumer" {
  triggers = { v = data.null_data_source.d5.outputs["r"] }
}"#,
    )]);
    assert!(!g.graph.node_weights().any(|n| n.is_barrier()));
    for (d, before) in [
        (
            "data.null_data_source.a1",
            &["data.null_data_source.d7", "null_resource.a"][..],
        ),
        (
            "data.null_data_source.b3",
            &["data.null_data_source.c5", "null_resource.b"],
        ),
        ("data.null_data_source.c5", &["null_resource.a"]),
        ("data.null_data_source.d7", &["null_resource.b"]),
        (
            "data.null_data_source.d1",
            &["data.null_data_source.d0", "null_resource.a"],
        ),
        ("data.null_data_source.d5", &["null_resource.a"]),
    ] {
        assert_eq!(deps(&g, d), before, "{d}");
    }
    let dot = oxid::dag::resource_graph::to_dot(&g.graph);
    // a1 2, b3 2, c5 1, d7 1, d0 1, d1 2, d5 1, consumer 1.
    assert_eq!(dot.matches(" -> ").count(), 11, "{dot}");
}

/// `depends_on = [var.x]` and `[local.y]` (terraform-google-modules' `routes` writes
/// `depends_on = [var.module_depends_on]`): what the value reads, as OpenTofu's edge to the
/// variable or local gives; an undeclared one is refused.
#[test]
fn test_depends_on_a_variable_or_local() {
    let g = graph(&[
        (
            "main.tf",
            r#"resource "null_resource" "first" {}
module "m" {
  source = "./m"
  after  = [null_resource.first.id]
}"#,
        ),
        (
            "m/main.tf",
            r#"variable "after" { default = [] }
resource "null_resource" "other" {}
locals { wait = [null_resource.other.id] }
resource "null_resource" "a" { depends_on = [var.after] }
resource "null_resource" "b" { depends_on = [local.wait] }"#,
        ),
    ]);
    assert_eq!(
        deps(&g, "module.m.null_resource.a"),
        ["null_resource.first"]
    );
    assert_eq!(
        deps(&g, "module.m.null_resource.b"),
        ["module.m.null_resource.other"]
    );
    let e = err(&[(
        "main.tf",
        r#"resource "null_resource" "r" { depends_on = [var.nope] }"#,
    )]);
    assert!(e.contains("depends_on refers to `var.nope`"), "{e}");
    let e = err(&[(
        "main.tf",
        "variable \"v\" { default = {} }\nresource \"null_resource\" \"r\" { depends_on = [var.v.x] }",
    )]);
    assert!(e.contains("must be to a whole object"), "{e}");
}

#[test]
fn test_destroy_order_is_the_reverse_across_modules() {
    let (_dir, ws) = tree(EDGES);
    let vars = build_variable_defaults(&ws).unwrap();
    let (g, n) =
        oxid::dag::resource_graph::build_destroy_dag(&ws, &build_provider_map(&ws), &vars).unwrap();
    let order = oxid::dag::resource_graph::reverse_topological_order(&g).unwrap();
    let pos = |a: &str| order.iter().position(|i| *i == n[a]).unwrap();
    // What reads a module output is destroyed before what the output reads.
    assert!(pos("null_resource.reader[0]") < pos("module.c[0].null_resource.a"));
    assert!(pos("module.c[1].null_resource.a") < pos("null_resource.src"));
    assert!(pos("null_resource.after_d") < pos("module.d.module.inner.null_resource.z"));
    assert!(pos("module.d.null_resource.x") < pos("null_resource.other"));
}

// ─── Providers ──────────────────────────────────────────────────────────────

const PROVIDERS: &str = r#"terraform {
  required_providers {
    null = { source = "hashicorp/null" }
  }
}
provider "null" { alias = "two" }
"#;

#[test]
fn test_provider_inheritance_and_passing() {
    let g = graph(&[
        (
            "main.tf",
            &format!(
                r#"{PROVIDERS}
module "inherits" {{ source = "./plain" }}
module "passed" {{
  source    = "./aliased"
  providers = {{ null.other = null.two }}
}}
module "as_default" {{
  source    = "./plain"
  providers = {{ null = null.two }}
}}"#
            ),
        ),
        (
            "plain/main.tf",
            r#"resource "null_resource" "r" {}
module "deeper" { source = "./deeper" }"#,
        ),
        ("plain/deeper/main.tf", r#"resource "null_resource" "r" {}"#),
        (
            "aliased/main.tf",
            r#"terraform {
  required_providers {
    null = {
      source                = "hashicorp/null"
      configuration_aliases = [null.other]
    }
  }
}
resource "null_resource" "r" { provider = null.other }
resource "null_resource" "d" {}"#,
        ),
    ]);
    assert_eq!(
        provider_of(&g, "module.inherits.null_resource.r"),
        "hashicorp/null"
    );
    assert_eq!(
        provider_of(&g, "module.inherits.module.deeper.null_resource.r"),
        "hashicorp/null"
    );
    assert_eq!(
        provider_of(&g, "module.passed.null_resource.r"),
        "hashicorp/null.two"
    );
    assert_eq!(
        provider_of(&g, "module.passed.null_resource.d"),
        "hashicorp/null"
    );
    // A passed default reaches the modules it calls by inheritance.
    assert_eq!(
        provider_of(&g, "module.as_default.null_resource.r"),
        "hashicorp/null.two"
    );
    assert_eq!(
        provider_of(&g, "module.as_default.module.deeper.null_resource.r"),
        "hashicorp/null.two"
    );
}

#[test]
fn test_a_child_provider_block_configures_its_module() {
    let g = graph(&[
        ("main.tf", r#"module "own" { source = "./own" }"#),
        (
            "own/main.tf",
            r#"provider "null" {}
provider "random" { alias = "x" }
resource "null_resource" "r" {}
resource "random_pet" "p" { provider = random.x }
module "below" { source = "./below" }"#,
        ),
        ("own/below/main.tf", r#"resource "null_resource" "r" {}"#),
    ]);
    // An empty block in a child not passed a configuration is the child's own.
    assert_eq!(
        provider_of(&g, "module.own.null_resource.r"),
        "module.own.provider[\"registry.terraform.io/hashicorp/null\"]"
    );
    assert_eq!(
        provider_of(&g, "module.own.random_pet.p"),
        "module.own.provider[\"registry.terraform.io/hashicorp/random\"].x"
    );
    assert_eq!(
        provider_of(&g, "module.own.module.below.null_resource.r"),
        "module.own.provider[\"registry.terraform.io/hashicorp/null\"]"
    );
}

#[test]
fn test_provider_refusals_match_opentofu() {
    // A configuration_aliases entry not passed (tofu: "Missing required provider
    // configuration").
    let e = err(&[
        (
            "main.tf",
            &format!("{PROVIDERS}\nmodule \"m\" {{ source = \"./m\" }}"),
        ),
        (
            "m/main.tf",
            r#"terraform {
  required_providers {
    null = {
      source                = "hashicorp/null"
      configuration_aliases = [null.other]
    }
  }
}"#,
        ),
    ]);
    assert!(
        e.contains("module.m: Missing required provider configuration"),
        "{e}"
    );

    // An alias neither configured nor passed (tofu: "Provider configuration not present").
    let e = err(&[
        ("main.tf", r#"module "m" { source = "./m" }"#),
        (
            "m/main.tf",
            r#"resource "null_resource" "r" { provider = null.nope }"#,
        ),
    ]);
    assert!(e.contains("Provider configuration not present"), "{e}");

    // A provider block in a module called with count (tofu: "Module is incompatible with
    // count, for_each, enabled and depends_on"), also deeper down.
    for call in [
        "count = 1",
        "for_each = toset([])",
        "depends_on = [null_resource.x]",
    ] {
        let e = err(&[
            (
                "main.tf",
                &format!(
                    "resource \"null_resource\" \"x\" {{}}\nmodule \"m\" {{\n  source = \"./m\"\n  {call}\n}}"
                ),
            ),
            ("m/main.tf", r#"module "n" { source = "./n" }"#),
            ("m/n/main.tf", r#"provider "null" { foo = "bar" }"#),
        ]);
        assert!(
            e.contains("Module is incompatible with count, for_each, enabled and depends_on"),
            "{e}"
        );
    }

    // Passing a configuration the caller does not have (tofu: "missing provider
    // module.a.provider[...]").
    let e = err(&[
        (
            "main.tf",
            &format!("{PROVIDERS}\nmodule \"a\" {{ source = \"./a\" }}"),
        ),
        (
            "a/main.tf",
            r#"module "b" {
  source    = "../b"
  providers = { null = null }
}"#,
        ),
        ("b/main.tf", r#"resource "null_resource" "x" {}"#),
    ]);
    assert!(
        e.contains("module.a.module.b: missing provider module.a.provider["),
        "{e}"
    );

    // A non-empty block cannot also be passed (tofu: "Cannot override provider
    // configuration").
    let e = err(&[
        (
            "main.tf",
            &format!(
                "{PROVIDERS}\nmodule \"m\" {{\n  source = \"./m\"\n  providers = {{ null = null }}\n}}"
            ),
        ),
        ("m/main.tf", r#"provider "null" { foo = "bar" }"#),
    ]);
    assert!(e.contains("Cannot override provider configuration"), "{e}");
}

// ─── Validation ─────────────────────────────────────────────────────────────

#[test]
fn test_static_checks_see_inside_children() {
    let (_dir, ws) = tree(&[
        ("main.tf", r#"module "m" { source = "./m" }"#),
        (
            "m/main.tf",
            r#"resource "null_resource" "r" { triggers = { v = var.undeclared } }"#,
        ),
    ]);
    let e = format!(
        "{:#}",
        oxid::executor::eval::check_workspace_static(&ws).unwrap_err()
    );
    assert!(e.contains("module.m.null_resource.r"), "{e}");
    assert!(e.contains("var.undeclared"), "{e}");

    let (_dir, ws) = tree(&[
        ("main.tf", r#"module "m" { source = "./m" }"#),
        (
            "m/main.tf",
            r#"resource "null_resource" "n" { count = 2 }
output "o" { value = null_resource.n.id }"#,
        ),
    ]);
    let errors = oxid::dag::validation::validate_count_references(&ws);
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].source, "module.m.output.o");
    assert_eq!(errors[0].ref_address, "null_resource.n");
}

// ─── Scale ──────────────────────────────────────────────────────────────────

/// Shaped like terraform-aws-modules/security-group: 53 calls of one root module through
/// `../../`, each with several resources counting over its inputs.
#[test]
fn test_fifty_three_calls_build_in_bounded_time() {
    let mut files: Vec<(String, String)> = vec![(
        "main.tf".into(),
        r#"variable "rules" {
  default = ["a", "b", "c", "d"]
}
resource "null_resource" "base" {
  count    = length(var.rules)
  triggers = { r = var.rules[count.index] }
}
resource "null_resource" "named" {
  for_each = toset(var.rules)
  triggers = { id = null_resource.base[0].id }
}
output "ids" { value = null_resource.base[*].id }"#
            .into(),
    )];
    let mut root = String::new();
    for i in 0..53 {
        files.push((
            format!("modules/m{i}/main.tf"),
            format!(
                r#"variable "rules" {{ default = [] }}
module "sg" {{
  source = "../../"
  rules  = concat(var.rules, ["x{i}"])
}}
output "ids" {{ value = module.sg.ids }}"#
            ),
        ));
        root.push_str(&format!(
            "module \"m{i}\" {{\n  source = \"./pkg/modules/m{i}\"\n  rules = [\"r{i}\"]\n}}\n"
        ));
    }
    let dir = tempfile::tempdir().unwrap();
    for (name, src) in &files {
        let p = dir.path().join("pkg").join(name);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, src).unwrap();
    }
    std::fs::write(dir.path().join("main.tf"), root).unwrap();
    // `../../` of each pkg/modules/m{i} is the package root: the security group itself.
    let ws = load_workspace(dir.path()).unwrap();
    let started = Instant::now();
    let g = build(&ws, Expansion::Data(&HashMap::new())).unwrap();
    let took = started.elapsed();
    // 53 calls of the package, each with two rules: 2 `count` and 2 `for_each` instances.
    assert_eq!(g.nodes.len(), 53 * 4);
    assert!(took < Duration::from_secs(5), "{took:?}");
}

/// 3,000 resources whose `for_each` reads another's instances wait for it, then expand
/// together (every waiting expansion is evaluated again once per pass, not once per other).
#[test]
fn test_many_waiting_expansions_build_in_bounded_time() {
    let mut src = String::from(
        "variable \"keys\" { default = [\"a\", \"b\"] }\n\
         resource \"null_resource\" \"base\" { for_each = toset(var.keys) }\n",
    );
    for i in 0..3000 {
        src.push_str(&format!(
            "resource \"null_resource\" \"r{i}\" {{ for_each = null_resource.base }}\n"
        ));
    }
    let (_dir, ws) = tree(&[("main.tf", &src)]);
    let started = Instant::now();
    let g = build(&ws, Expansion::Data(&HashMap::new())).unwrap();
    let took = started.elapsed();
    assert_eq!(g.nodes.len(), 2 + 3000 * 2);
    // `r2999` comes after `base` through its barrier (12,000 edges from it).
    for r in ["null_resource.r7[\"b\"]", "null_resource.r2999[\"a\"]"] {
        assert_eq!(
            deps(&g, r),
            ["null_resource.base[\"a\"]", "null_resource.base[\"b\"]"]
        );
    }
    assert!(took < Duration::from_secs(20), "{took:?}");
}

/// Expanded from stored rows: a chain through a module output that waits on a data source
/// still orders the destroy (what reads the output goes first).
#[test]
fn test_state_expansion_keeps_edges_through_module_outputs() {
    let (_dir, ws) = tree(&[
        (
            "main.tf",
            r#"module "x" {
  source = "./x"
  v      = module.a.ids
}
module "a" { source = "./a" }"#,
        ),
        (
            "a/main.tf",
            r#"data "null_data_source" "n" { inputs = { n = "2" } }
resource "null_resource" "r" { count = tonumber(data.null_data_source.n.outputs.n) }
output "ids" { value = null_resource.r[*].id }"#,
        ),
        (
            "x/main.tf",
            r#"variable "v" {}
resource "null_resource" "q" { count = length(var.v) }"#,
        ),
    ]);
    let rows: Vec<String> = [
        "module.a.null_resource.r[0]",
        "module.a.null_resource.r[1]",
        "module.x.null_resource.q[0]",
        "module.x.null_resource.q[1]",
    ]
    .map(String::from)
    .to_vec();
    let vars = build_variable_defaults(&ws).unwrap();
    let g = build_graph(
        &ws,
        &build_provider_map(&ws),
        &vars,
        Expansion::State(&rows),
        true,
    )
    .unwrap();
    assert_eq!(
        deps(&g, "module.x.null_resource.q[1]"),
        ["module.a.null_resource.r[0]", "module.a.null_resource.r[1]"]
    );
}

/// The values of a multi-instance data source must be every instance's or none: a partial
/// set would expand what reads it to the wrong instances.
#[test]
fn test_partial_data_values_are_refused() {
    let (_dir, ws) = tree(&[(
        "main.tf",
        r#"data "null_data_source" "d" {
  for_each = toset(["a", "b"])
  inputs   = {}
}
resource "null_resource" "c" { count = length(data.null_data_source.d) }"#,
    )]);
    let one = HashMap::from([(
        "data.null_data_source.d[\"a\"]".to_string(),
        Value::object(Default::default()),
    )]);
    let e = format!("{:#}", build(&ws, Expansion::Data(&one)).err().unwrap());
    assert!(
        e.contains("data.null_data_source.d: values were given"),
        "{e}"
    );
    let both: HashMap<String, Value> = ["a", "b"]
        .map(|k| {
            let address = format!("data.null_data_source.d[\"{k}\"]");
            (address, Value::object(Default::default()))
        })
        .into_iter()
        .collect();
    let g = build(&ws, Expansion::Data(&both)).unwrap();
    assert!(g.nodes.contains_key("null_resource.c[1]"));
}

/// Checked with `tofu graph -type=plan`: an output of a module whose call has `depends_on`
/// waits for `module.d (expand)`, so what reads even a constant output waits for the call's
/// `depends_on`; `depends_on = [module.d.name]` and `[module.e[0]]` are accepted.
#[test]
fn test_outputs_wait_for_their_call_and_depends_on_names_outputs_and_instances() {
    let g = graph(&[
        (
            "main.tf",
            r#"resource "null_resource" "other" {}
resource "null_resource" "src" {}
module "d" {
  source     = "./d"
  depends_on = [null_resource.other]
  name       = null_resource.src.id
}
module "e" {
  source = "./d"
  count  = 1
  name   = "x"
}
resource "null_resource" "reader" { triggers = { c = module.d.const } }
resource "null_resource" "by_output" { depends_on = [module.d.name] }
resource "null_resource" "by_instance" { depends_on = [module.e[0]] }"#,
        ),
        (
            "d/main.tf",
            r#"variable "name" {}
resource "null_resource" "in" {}
output "const" { value = "c" }
output "name" { value = var.name }"#,
        ),
    ]);
    assert_eq!(deps(&g, "null_resource.reader"), ["null_resource.other"]);
    assert_eq!(
        deps(&g, "null_resource.by_output"),
        ["null_resource.other", "null_resource.src"]
    );
    assert_eq!(
        deps(&g, "null_resource.by_instance"),
        ["module.e[0].null_resource.in"]
    );
}

/// Checked with `tofu plan`: a `for_each` over a module output built from a `for_each`
/// resource of the child expands by its keys (4 to add), also into a counted call.
#[test]
fn test_for_each_over_a_module_output_of_instances_expands() {
    let g = graph(&[
        (
            "main.tf",
            r#"module "c" { source = "./c" }
resource "null_resource" "use" { for_each = module.c.ids }
module "d" {
  source = "./d"
  count  = 1
  things = { for k, v in module.c.ids : k => v }
}"#,
        ),
        (
            "c/main.tf",
            r#"resource "null_resource" "r" { for_each = toset(["p", "q"]) }
output "ids" { value = { for k, v in null_resource.r : k => v.id } }"#,
        ),
        (
            "d/main.tf",
            r#"variable "things" {}
resource "null_resource" "r" { for_each = var.things }"#,
        ),
    ]);
    for a in [
        "null_resource.use[\"p\"]",
        "null_resource.use[\"q\"]",
        "module.d[0].null_resource.r[\"q\"]",
    ] {
        assert!(g.nodes.contains_key(a), "{a}: {:?}", addresses(&g));
    }
}

/// Checked with `tofu graph -type=plan`: `length(module.c)` and `module.c[1]` wait for
/// `module.c (close)`, and so does `depends_on = [module.c[0]]`: every instance's nodes,
/// also one no output reads.
#[test]
fn test_whole_module_references_wait_for_every_node() {
    let g = graph(&[
        (
            "main.tf",
            r#"module "c" {
  source = "./c"
  count  = 2
}
resource "null_resource" "x" { count = length(module.c) }
resource "null_resource" "z" { triggers = { v = jsonencode(module.c[1]) } }
resource "null_resource" "d" { depends_on = [module.c[0]] }"#,
        ),
        (
            "c/main.tf",
            r#"resource "null_resource" "in" {}
resource "null_resource" "hidden" {}
output "o" { value = null_resource.in.id }"#,
        ),
    ]);
    let all = [
        "module.c[0].null_resource.hidden",
        "module.c[0].null_resource.in",
        "module.c[1].null_resource.hidden",
        "module.c[1].null_resource.in",
    ];
    for a in ["null_resource.x[1]", "null_resource.z", "null_resource.d"] {
        assert_eq!(deps(&g, a), all, "{a}");
    }
}

/// A chain of 1,000 `for_each` resources, each over the one before, expands in one pass.
#[test]
fn test_a_chain_of_expansions_builds_in_bounded_time() {
    let mut src = String::from("resource \"null_resource\" \"r0\" { for_each = toset([\"a\"]) }\n");
    for i in 1..1000 {
        src.push_str(&format!(
            "resource \"null_resource\" \"r{i}\" {{ for_each = null_resource.r{} }}\n",
            i - 1
        ));
    }
    let (_dir, ws) = tree(&[("main.tf", &src)]);
    let started = Instant::now();
    let g = build(&ws, Expansion::Data(&HashMap::new())).unwrap();
    assert_eq!(g.nodes.len(), 1000);
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );
}

/// cloudposse/terraform-null-label 0.25.0 (the vendored fixture, pure computation): resources
/// expand by its outputs, through two calls chained by `context`.
#[test]
fn test_expansion_over_the_cloudposse_label_outputs() {
    let dir = tempfile::tempdir().unwrap();
    let copy = std::process::Command::new("cp")
        .args(["-R", "tests/fixtures/modules/eval/cloudposse-label/."])
        .arg(dir.path())
        .status()
        .unwrap();
    assert!(copy.success());
    let mut main = std::fs::read_to_string(dir.path().join("main.tf")).unwrap();
    main.push_str(
        r#"
resource "null_resource" "tag" { for_each = module.label.tags }
resource "null_resource" "attr" { count = length(module.child.attributes) }
"#,
    );
    std::fs::write(dir.path().join("main.tf"), main).unwrap();
    let ws = load_workspace(dir.path()).unwrap();
    let g = build(&ws, Expansion::Data(&HashMap::new())).unwrap();
    assert!(
        g.nodes.contains_key("null_resource.tag[\"Team\"]"),
        "{:?}",
        addresses(&g)
    );
    assert!(
        g.nodes.contains_key("null_resource.tag[\"Name\"]"),
        "{:?}",
        addresses(&g)
    );
    assert!(
        g.nodes.contains_key("null_resource.attr[0]"),
        "{:?}",
        addresses(&g)
    );
}

// ─── Design 0007, track B: `enabled`, provisioners, checks, imports ─────────
//
// Configurations the loader still refuses until the engine runs them (provisioners, checks,
// imports) are parsed with `parse_hcl`; expected texts are `tofu plan`'s (OpenTofu 1.11.5).

fn parsed(src: &str) -> WorkspaceConfig {
    oxid::hcl::parser::parse_hcl(src, std::path::Path::new("main.tf")).unwrap()
}

fn eval_in(ws: &WorkspaceConfig, src: &str) -> anyhow::Result<serde_json::Value> {
    let c = oxid::executor::engine::EvalContext::for_workspace(
        ws,
        build_variable_defaults(ws).unwrap(),
        std::sync::Arc::new(dashmap::DashMap::new()),
    );
    let e = oxid::hcl::parser::parse_expression_str(src).unwrap();
    oxid::executor::eval::eval_expression(&e, &c)
}

/// `enabled`: one instance without a key when true, none when false, for resources, data
/// sources and module calls; what it reads comes first; a disabled object reads as null.
#[test]
fn enabled_expands_to_one_instance_or_none() {
    let (_dir, ws) = tree(&[
        (
            "main.tf",
            r#"
resource "terraform_data" "a" {
  lifecycle { enabled = true }
}
resource "terraform_data" "b" {
  lifecycle { enabled = false }
}
resource "terraform_data" "c" {
  lifecycle { enabled = length([terraform_data.a]) > 0 }
}
data "terraform_remote_state" "d" {
  backend = "local"
  lifecycle { enabled = false }
}
module "on" {
  source = "./m"
  lifecycle { enabled = true }
}
module "off" {
  source = "./m"
  lifecycle { enabled = false }
}
"#,
        ),
        (
            "m/main.tf",
            "resource \"terraform_data\" \"x\" {}\noutput \"o\" { value = \"1\" }\n",
        ),
    ]);
    let g = build(&ws, Expansion::Data(&HashMap::new())).unwrap();
    assert_eq!(
        addresses(&g),
        [
            "module.on.terraform_data.x",
            "terraform_data.a",
            "terraform_data.c"
        ],
    );
    assert_eq!(deps(&g, "terraform_data.c"), ["terraform_data.a"]);
    for (src, want) in [
        ("terraform_data.b == null", serde_json::json!(true)),
        ("try(terraform_data.b.id, \"fb\")", serde_json::json!("fb")),
        ("terraform_data.b[*]", serde_json::json!([])),
        (
            "data.terraform_remote_state.d == null",
            serde_json::json!(true),
        ),
        ("module.off == null", serde_json::json!(true)),
        ("try(module.off.o, \"fb\")", serde_json::json!("fb")),
        ("module.on.o", serde_json::json!("1")),
    ] {
        assert_eq!(eval_in(&ws, src).unwrap(), want, "{src}");
    }
    let e = format!("{:#}", eval_in(&ws, "terraform_data.b.id").unwrap_err());
    assert!(e.contains("null"), "{e}");
}

#[test]
fn enabled_values_refused_as_tofu_refuses_them() {
    for (value, want) in [
        (
            "null",
            "The given \"enabled\" argument value is unsuitable: the given value is null.",
        ),
        (
            "\"yes\"",
            "The given \"enabled\" argument value is unsuitable: a bool is required.",
        ),
        (
            "sensitive(true)",
            "Sensitive values, or values derived from sensitive values, cannot be used in \
             \"enabled\" arguments. If used, the sensitive value would be exposed by whether an \
             instance is present.",
        ),
    ] {
        let src = format!(
            "resource \"terraform_data\" \"a\" {{\n  lifecycle {{ enabled = {value} }}\n}}\n"
        );
        let e = err(&[("main.tf", &src)]);
        assert!(
            e.contains(&format!(
                "terraform_data.a: Invalid enabled argument: {want}"
            )),
            "{value}: {e}"
        );
    }
    // An object's `enabled` reading the object itself is a cycle, not a recursion.
    let e = err(&[(
        "main.tf",
        "resource \"terraform_data\" \"s\" {\n  lifecycle { enabled = terraform_data.s.id != \"\" }\n}\n",
    )]);
    assert!(e.contains("cycle"), "{e}");
    // Not known at plan: the expansion waits for the resource it reads, then refuses.
    for block in ["resource \"terraform_data\" \"a\"", "module \"m\""] {
        let src = format!(
            "resource \"terraform_data\" \"u\" {{\n  input = true\n}}\n{block} {{\n  {}lifecycle {{ enabled = terraform_data.u.output }}\n}}\n",
            if block.starts_with("module") { "source = \"./m\"\n  " } else { "" }
        );
        let g = graph(&[("main.tf", &src), ("m/main.tf", "")]);
        let p = g
            .pending
            .first()
            .unwrap_or_else(|| panic!("{block}: nothing pending"));
        assert!(
            p.error.ends_with(
                "Invalid enabled argument: The given \"enabled\" argument value is derived from \
                 a value that won't be known until the apply phase, so oxid cannot determine \
                 whether an instance of this object is declared or not."
            ),
            "{block}: {}",
            p.error
        );
    }
}

/// What provisioners and connection blocks read is applied first; what a node carries that
/// oxid cannot run is listed on it.
#[test]
fn provisioner_references_are_edges_and_unsupported_ones_are_listed() {
    let ws = parsed(
        r#"
resource "terraform_data" "b" {}
resource "terraform_data" "c" {}
resource "terraform_data" "d" {}
resource "terraform_data" "a" {
  # Its own connection may read only `self`: it has a destroy-time provisioner. WinRM: what
  # oxid cannot run, inherited by both provisioners below.
  connection {
    type = "winrm"
    host = self.id
  }
  provisioner "local-exec" {
    command     = "echo ${terraform_data.b.id} ${self.id}"
    environment = { C = terraform_data.c.id }
  }
  provisioner "remote-exec" {
    inline = ["x"]
    connection {
      host = terraform_data.d.id
    }
  }
  provisioner "file" {
    when        = destroy
    source      = "a"
    destination = "b"
  }
}
"#,
    );
    let g = build(&ws, Expansion::Data(&HashMap::new())).unwrap();
    assert_eq!(
        deps(&g, "terraform_data.a"),
        ["terraform_data.b", "terraform_data.c", "terraform_data.d"]
    );
    let DagNode::Resource { unsupported, .. } = &g.graph[g.nodes["terraform_data.a"]] else {
        panic!("not a resource");
    };
    let listed: Vec<(&str, oxid::config::types::ProvisionerWhen)> = unsupported
        .iter()
        .map(|u| (u.what.as_str(), u.when))
        .collect();
    use oxid::config::types::ProvisionerWhen::{Create, Destroy};
    assert_eq!(
        listed,
        [
            ("provisioner \"remote-exec\" (WinRM)", Create),
            ("provisioner \"file\" (WinRM)", Destroy)
        ]
    );
    assert!(unsupported.iter().all(|u| u.location.is_some()));
    // A node with a `local-exec` only lists nothing.
    let DagNode::Resource { unsupported, .. } = &g.graph[g.nodes["terraform_data.b"]] else {
        panic!("not a resource");
    };
    assert!(unsupported.is_empty());
}

#[test]
fn destroy_provisioners_reference_only_self_count_index_and_each_key() {
    let refused = [
        "command = \"echo ${terraform_data.b.id}\"",
        "command = var.x",
        "command = local.l",
        "command = each.value",
        "command = data.terraform_remote_state.s.outputs",
    ];
    let text = "Invalid reference from destroy provisioner: Destroy-time provisioners and their \
                connection configurations may only reference attributes of the related \
                resource, via 'self', 'count.index', or 'each.key'.";
    let wrap = |body: &str, conn: &str| {
        format!(
            "variable \"x\" {{ default = 1 }}\nlocals {{ l = 1 }}\nresource \"terraform_data\" \"b\" {{}}\nresource \"terraform_data\" \"a\" {{\n  for_each = toset([\"k\"])\n{conn}  provisioner \"local-exec\" {{\n    when = destroy\n    {body}\n  }}\n}}\n"
        )
    };
    for body in refused {
        let ws = parsed(&wrap(body, ""));
        for e in [
            format!(
                "{:#}",
                build(&ws, Expansion::Data(&HashMap::new())).err().unwrap()
            ),
            format!(
                "{:#}",
                oxid::executor::eval::check_workspace_static(&ws).unwrap_err()
            ),
        ] {
            assert!(
                e.contains("terraform_data.a (main.tf:6): ") && e.contains(text),
                "{body}: {e}"
            );
        }
    }
    // The resource's own connection block too, when it has a destroy-time provisioner.
    let ws = parsed(&wrap(
        "command = \"x\"",
        "  connection {\n    host = terraform_data.b.id\n  }\n",
    ));
    let e = format!(
        "{:#}",
        build(&ws, Expansion::Data(&HashMap::new())).err().unwrap()
    );
    assert!(e.contains(text), "{e}");
    // And a `removed` block's.
    let ws = parsed("removed {\n  from = terraform_data.gone\n  provisioner \"local-exec\" {\n    when    = destroy\n    command = var.x\n  }\n}\nvariable \"x\" { default = 1 }\n");
    let e = format!(
        "{:#}",
        build(&ws, Expansion::Data(&HashMap::new())).err().unwrap()
    );
    assert!(
        e.contains("removed { from = terraform_data.gone }") && e.contains(text),
        "{e}"
    );
    // What tofu allows: `self`, `each.key`, `path`, `terraform.workspace`, functions and
    // `for` variables; and anything in a create-time provisioner.
    let ws = parsed(&wrap(
        "command = \"${self.id} ${each.key} ${path.module} ${terraform.workspace} ${terraform.applying} ${upper(\"x\")} ${join(\",\", [for s in [\"a\"] : s])}\"",
        "",
    ));
    build(&ws, Expansion::Data(&HashMap::new())).unwrap();
    let ws = parsed(
        "resource \"terraform_data\" \"a\" {\n  count = 1\n  provisioner \"local-exec\" {\n    when = destroy\n    command = count.index\n  }\n  provisioner \"local-exec\" {\n    command = var.x\n  }\n}\nvariable \"x\" { default = 1 }\n",
    );
    build(&ws, Expansion::Data(&HashMap::new())).unwrap();
}

/// A `check` block is a leaf after its scoped data source and what its assertions read; the
/// scoped data source is a data source node naming its check, which nothing else may read.
#[test]
fn check_blocks_are_leaves_with_scoped_data_sources() {
    let check = r#"
resource "terraform_data" "z" {}
check "c" {
  data "terraform_remote_state" "s" {
    backend = "local"
    config  = { path = "x.tfstate" }
  }
  assert {
    condition     = terraform_data.z.id != ""
    error_message = "m"
  }
}
"#;
    let ws = parsed(check);
    let g = build(&ws, Expansion::Data(&HashMap::new())).unwrap();
    assert_eq!(
        deps(&g, "check.c"),
        ["data.terraform_remote_state.s", "terraform_data.z"]
    );
    let DagNode::DataSource { scoped_check, .. } =
        &g.graph[g.nodes["data.terraform_remote_state.s"]]
    else {
        panic!("not a data source");
    };
    assert_eq!(scoped_check.as_deref(), Some("c"));
    assert!(matches!(g.graph[g.nodes["check.c"]], DagNode::Check { .. }));
    // Read from outside the check: OpenTofu's error, at plan and at validate.
    let ws = parsed(&format!(
        "{check}output \"o\" {{ value = data.terraform_remote_state.s.outputs }}\n"
    ));
    let want = "Reference to scoped resource: The referenced data resource \
                \"terraform_remote_state\" \"s\" is not available from this context.";
    let e = format!(
        "{:#}",
        build(&ws, Expansion::Data(&HashMap::new())).err().unwrap()
    );
    assert!(e.contains(want), "{e}");
    let e = format!(
        "{:#}",
        oxid::executor::eval::check_workspace_static(&ws).unwrap_err()
    );
    assert!(e.contains(want), "{e}");
}

/// `import` blocks: each expanded to an instance address the configuration has, with its id,
/// and ordered after what `id` reads; OpenTofu's errors otherwise.
#[test]
fn import_blocks_expand_to_configured_instances() {
    let imports = |ws: &WorkspaceConfig| -> Vec<(String, Option<String>)> {
        let g = build(ws, Expansion::Data(&HashMap::new())).unwrap();
        (g.imports.iter())
            .map(|(a, t)| (a.clone(), t.id.clone()))
            .collect()
    };
    let ws = parsed(
        r#"
resource "terraform_data" "a" {}
resource "terraform_data" "f" {
  for_each = toset(["p", "q"])
}
import {
  to = terraform_data.a
  id = "x"
}
import {
  for_each = { p = "id1", q = "id2" }
  to       = terraform_data.f[each.key]
  id       = each.value
}
"#,
    );
    let s = |x: &str| Some(x.to_string());
    assert_eq!(
        imports(&ws),
        [
            ("terraform_data.a".to_string(), s("x")),
            ("terraform_data.f[\"p\"]".to_string(), s("id1")),
            ("terraform_data.f[\"q\"]".to_string(), s("id2")),
        ]
    );
    // An id a data source gives is read during the plan: evaluated again then, the target
    // after the data source.
    let ws = parsed(
        "data \"terraform_remote_state\" \"s\" {\n  backend = \"local\"\n}\nresource \"terraform_data\" \"a\" {}\nimport {\n  to = terraform_data.a\n  id = data.terraform_remote_state.s.outputs.id\n}\n",
    );
    assert_eq!(imports(&ws), [("terraform_data.a".to_string(), None)]);
    let g = build(&ws, Expansion::Data(&HashMap::new())).unwrap();
    assert_eq!(
        deps(&g, "terraform_data.a"),
        ["data.terraform_remote_state.s"]
    );
    // So is one another resource gives, once planned (design 4.4: "an id read from another
    // resource, ordered after it").
    let ws = parsed(
        "resource \"terraform_data\" \"b\" {}\nresource \"terraform_data\" \"a\" {}\nimport {\n  to = terraform_data.a\n  id = terraform_data.b.id\n}\n",
    );
    assert_eq!(imports(&ws), [("terraform_data.a".to_string(), None)]);
    let g = build(&ws, Expansion::Data(&HashMap::new())).unwrap();
    assert_eq!(deps(&g, "terraform_data.a"), ["terraform_data.b"]);
    // Into a module instance (the loader refuses import blocks until the engine runs them,
    // so the block is added to the loaded tree).
    let (_dir, mut ws) = tree(&[
        (
            "main.tf",
            "module \"m\" {\n  source = \"./m\"\n  count  = 2\n}\n",
        ),
        ("m/main.tf", "resource \"terraform_data\" \"x\" {}\n"),
    ]);
    ws.imports = parsed("import {\n  to = module.m[1].terraform_data.x\n  id = \"i\"\n}\n").imports;
    assert_eq!(
        imports(&ws),
        [("module.m[1].terraform_data.x".to_string(), s("i"))]
    );
    // A destroy's graph has none.
    let vars = build_variable_defaults(&ws).unwrap();
    let g = build_graph(
        &ws,
        &build_provider_map(&ws),
        &vars,
        Expansion::Data(&HashMap::new()),
        true,
    )
    .unwrap();
    assert!(g.imports.is_empty());

    for (src, want) in [
        (
            "resource \"terraform_data\" \"a\" {}\nimport {\n  to = terraform_data.a\n  id = \"x\"\n}\nimport {\n  to = terraform_data.a\n  id = \"y\"\n}\n",
            "main.tf:6: Duplicate import configuration for \"terraform_data.a\": An import block \
             for the resource \"terraform_data.a\" was already declared at main.tf:2. A resource \
             can have only one import block.",
        ),
        (
            "resource \"terraform_data\" \"a\" {\n  count = 1\n}\nimport {\n  to = terraform_data.a[3]\n  id = \"x\"\n}\n",
            "Configuration for import target does not exist: The configuration for the given \
             import terraform_data.a[3] does not exist. All target instances must have an \
             associated configuration to be imported.",
        ),
        (
            "import {\n  to = terraform_data.zz\n  id = \"x\"\n}\n",
            "The configuration for the given import terraform_data.zz does not exist.",
        ),
        (
            "data \"terraform_remote_state\" \"s\" {\n  backend = \"local\"\n}\nimport {\n  to = data.terraform_remote_state.s\n  id = \"x\"\n}\n",
            "Only managed resources can be imported.",
        ),
    ] {
        let ws = parsed(src);
        let e = format!("{:#}", build(&ws, Expansion::Data(&HashMap::new())).err().unwrap());
        assert!(e.contains(want), "{src}\n{e}");
    }
}
