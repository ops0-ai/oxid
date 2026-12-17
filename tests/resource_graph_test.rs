//! Instance-level dependency edges: a reference whose index is known before planning
//! (`x[count.index]`, `x[each.key]`, a literal) links only the instance it names; any other
//! reference links every instance.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};

use oxid::dag::resource_graph::{build_destroy_dag, build_resource_dag, ResourceGraph};
use oxid::dag::walker::{DagWalker, NodeExecutor, NodeStatus, WalkMode};
use oxid::executor::engine::{build_provider_map, build_variable_defaults};
use oxid::hcl::parser::parse_hcl;
use petgraph::graph::NodeIndex;

fn graph_of(src: &str, destroy: bool) -> (ResourceGraph, HashMap<String, NodeIndex>) {
    let ws = parse_hcl(src, Path::new("test.tf")).unwrap();
    let vars = build_variable_defaults(&ws).unwrap();
    let pm = build_provider_map(&ws);
    match destroy {
        true => build_destroy_dag(&ws, &pm, &vars).unwrap(),
        false => build_resource_dag(&ws, &pm, &vars).unwrap(),
    }
}

/// The addresses `to` depends on, sorted.
fn deps(graph: &ResourceGraph, nodes: &HashMap<String, NodeIndex>, to: &str) -> Vec<String> {
    let mut d: Vec<String> = graph
        .neighbors_directed(nodes[to], petgraph::Direction::Incoming)
        .map(|i| graph[i].address().to_string())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    d.sort();
    d
}

const SOURCES: &str = r#"
resource "a_b" "n" { count = 3 }
resource "a_b" "k" { for_each = toset(["x", "y", "z"]) }
"#;

#[test]
fn static_indexes_link_one_instance() {
    let src = format!(
        r#"{SOURCES}
resource "a_b" "by_count" {{
  count = 3
  v     = a_b.n[count.index].id
  t     = {{ nested = a_b.n[count.index].id }}
}}
resource "a_b" "by_key" {{
  for_each = toset(["x", "y", "z"])
  v        = a_b.k[each.key].id
}}
resource "a_b" "by_value" {{
  for_each = toset(["x", "y"])
  v        = "${{a_b.k[each.value].id}}-suffix"
}}
resource "a_b" "literal" {{
  n = a_b.n[1].id
  k = a_b.k["z"].id
}}
output "first" {{ value = a_b.n[0].id }}
"#
    );
    let (g, n) = graph_of(&src, false);
    for i in 0..3 {
        assert_eq!(
            deps(&g, &n, &format!("a_b.by_count[{i}]")),
            [format!("a_b.n[{i}]")]
        );
    }
    for k in ["x", "y", "z"] {
        assert_eq!(
            deps(&g, &n, &format!("a_b.by_key[\"{k}\"]")),
            [format!("a_b.k[\"{k}\"]")]
        );
    }
    assert_eq!(deps(&g, &n, "a_b.by_value[\"y\"]"), ["a_b.k[\"y\"]"]);
    assert_eq!(deps(&g, &n, "a_b.literal"), ["a_b.k[\"z\"]", "a_b.n[1]"]);
    assert_eq!(deps(&g, &n, "output.first"), ["a_b.n[0]"]);

    // Linear, not quadratic: one edge per dependent instance (literal: two, output: one)
    assert_eq!(g.edge_count(), 3 + 3 + 2 + 2 + 1);

    // Each dependent still comes after the instance it reads.
    let order = oxid::dag::resource_graph::topological_order(&g).unwrap();
    let pos = |a: &str| order.iter().position(|&i| i == n[a]).unwrap();
    for i in 0..3 {
        assert!(pos(&format!("a_b.n[{i}]")) < pos(&format!("a_b.by_count[{i}]")));
    }
}

#[test]
fn other_indexes_link_every_instance() {
    let all_n = ["a_b.n[0]", "a_b.n[1]", "a_b.n[2]"];
    let all_k = ["a_b.k[\"x\"]", "a_b.k[\"y\"]", "a_b.k[\"z\"]"];
    let src = format!(
        r#"{SOURCES}
variable "i" {{ default = 0 }}
locals {{ first = a_b.n[0].id }}
resource "a_b" "by_var"    {{ v = a_b.n[var.i].id }}
resource "a_b" "by_math"   {{
  count = 2
  v     = a_b.n[count.index + 1].id
}}
resource "a_b" "splat"     {{ v = a_b.n[*].id }}
resource "a_b" "whole"     {{ v = length(a_b.n) }}
resource "a_b" "via_local" {{ v = local.first }}
resource "a_b" "mixed"     {{
  count = 3
  one   = a_b.n[count.index].id
  every = a_b.n[*].id
}}
# count.index in a resource without count, each.key in one without for_each
resource "a_b" "no_count"  {{ v = a_b.n[count.index].id }}
# a string key into a count resource names no instance
resource "a_b" "wrong_kind" {{
  for_each = toset(["0"])
  v        = a_b.n[each.key].id
}}
# `each` bound by a for expression is not the instance's
resource "a_b" "shadowed"  {{
  for_each = toset(["x"])
  v        = [for each in [{{ key = "y" }}] : a_b.k[each.key].id]
}}
resource "a_b" "missing"   {{ v = a_b.n[7].id }}
"#
    );
    let (g, n) = graph_of(&src, false);
    for to in [
        "a_b.by_var",
        "a_b.by_math[0]",
        "a_b.splat",
        "a_b.whole",
        "a_b.mixed[1]",
        "a_b.no_count",
        "a_b.wrong_kind[\"0\"]",
        "a_b.missing",
    ] {
        assert_eq!(deps(&g, &n, to), all_n, "{to}");
    }
    // A literal index through a local names its instance too.
    assert_eq!(deps(&g, &n, "a_b.via_local"), ["a_b.n[0]"]);
    assert_eq!(deps(&g, &n, "a_b.shadowed[\"x\"]"), all_k);
}

/// An instance referring to a sibling instance is a cycle for the resource, as before (and as
/// destroy sees it): refused at plan, not created and then impossible to destroy.
#[test]
fn reference_to_a_sibling_instance_is_a_cycle() {
    let ws = parse_hcl(
        r#"resource "a_b" "n" {
  count = 2
  v     = count.index == 0 ? "" : a_b.n[0].id
}"#,
        Path::new("test.tf"),
    )
    .unwrap();
    let vars = build_variable_defaults(&ws).unwrap();
    let pm = build_provider_map(&ws);
    for (destroy, built) in [
        (false, build_resource_dag(&ws, &pm, &vars)),
        (true, build_destroy_dag(&ws, &pm, &vars)),
    ] {
        let e = built.map(|_| ()).unwrap_err();
        assert!(
            format!("{e:#}").contains("Circular"),
            "destroy={destroy}: {e:#}"
        );
    }
}

#[test]
fn destroy_graph_keeps_resource_level_edges() {
    let src = format!(
        r#"{SOURCES}
resource "a_b" "by_count" {{
  count = 3
  v     = a_b.n[count.index].id
}}
"#
    );
    let (g, n) = graph_of(&src, true);
    assert_eq!(
        deps(&g, &n, "a_b.by_count[0]"),
        ["a_b.n[0]", "a_b.n[1]", "a_b.n[2]"]
    );
}

/// The walker starts a node only once every dependency succeeded, and with exact edges
/// `b[i]` waits for `a[i]` only.
#[tokio::test]
async fn walker_runs_dependents_after_their_instance() {
    let (g, n) = graph_of(
        r#"
resource "a_b" "a" { count = 20 }
resource "a_b" "b" {
  count = 20
  v     = a_b.a[count.index].id
}
resource "a_b" "c" { v = a_b.b[*].id }
"#,
        false,
    );
    let done: Arc<Mutex<Vec<String>>> = Arc::default();
    let b0_done = Arc::new(tokio::sync::Notify::new());
    let (d, b0) = (Arc::clone(&done), Arc::clone(&b0_done));
    let exec: NodeExecutor = Box::new(move |_, node| {
        let (d, b0) = (Arc::clone(&d), Arc::clone(&b0));
        let addr = node.address().to_string();
        Box::pin(async move {
            // a[19] finishes only after b[0]: b[0] must not wait for it.
            if addr == "a_b.a[19]" {
                b0.notified().await;
            }
            d.lock().unwrap().push(addr.clone());
            if addr == "a_b.b[0]" {
                b0.notify_one();
            }
            Ok(None)
        })
    });
    let walker = DagWalker::new(8);
    let walk = walker.walk(&g, Arc::new(exec), WalkMode::Plan);
    let results = tokio::time::timeout(std::time::Duration::from_secs(10), walk)
        .await
        .expect("b[0] waited for a[19]")
        .unwrap();
    assert_eq!(results.len(), n.len());
    assert!(results.iter().all(|r| r.status == NodeStatus::Succeeded));
    let done = done.lock().unwrap();
    let pos = |a: &str| done.iter().position(|x| x == a).unwrap();
    for i in 0..20 {
        assert!(pos(&format!("a_b.a[{i}]")) < pos(&format!("a_b.b[{i}]")));
        assert!(pos(&format!("a_b.b[{i}]")) < pos("a_b.c"));
    }
    assert!(pos("a_b.b[0]") < pos("a_b.a[19]"), "b[0] waited for a[19]");
}

/// A walk limited to a node set (`-target`) runs only those nodes.
#[tokio::test]
async fn walker_runs_only_the_given_nodes() {
    let (g, n) = graph_of(
        r#"
resource "a_b" "a" { count = 3 }
resource "a_b" "b" {
  count = 3
  v     = a_b.a[count.index].id
}
"#,
        false,
    );
    let only: HashSet<NodeIndex> = [n["a_b.a[1]"], n["a_b.b[1]"]].into();
    let ran: Arc<Mutex<Vec<String>>> = Arc::default();
    let r = Arc::clone(&ran);
    let exec: NodeExecutor = Box::new(move |_, node| {
        r.lock().unwrap().push(node.address().to_string());
        Box::pin(async { Ok(None) })
    });
    let results = DagWalker::new(4)
        .only(only)
        .walk(&g, Arc::new(exec), WalkMode::Plan)
        .await
        .unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(*ran.lock().unwrap(), ["a_b.a[1]", "a_b.b[1]"]);
}

/// The graph builder refuses two nodes at one address (a duplicate declaration that reached
/// it without the loader's check) instead of keeping one and planning both.
#[test]
fn duplicate_instance_address_is_rejected() {
    let ws = parse_hcl(
        "resource \"a_b\" \"x\" {}\nresource \"a_b\" \"x\" {}\n",
        Path::new("test.tf"),
    )
    .unwrap();
    let vars = build_variable_defaults(&ws).unwrap();
    let err = build_resource_dag(&ws, &build_provider_map(&ws), &vars).unwrap_err();
    assert!(
        format!("{err:#}").contains("a_b.x: declared more than once"),
        "{err:#}"
    );
}

/// P1-13: `try()` has the type of its first argument that evaluates, as in Terraform: a list
/// there is refused even when a later argument is a set, and a set there is accepted. A
/// conditional or `coalesce` of a list and a set unifies to a list, as in OpenTofu.
#[test]
fn for_each_try_is_judged_by_its_first_successful_argument() {
    let build = |for_each: &str| {
        let src = format!(
            "variable \"l\" {{\n  type    = list(string)\n  default = [\"a\", \"a\"]\n}}\n\
             variable \"s\" {{\n  type    = set(string)\n  default = [\"a\"]\n}}\n\
             resource \"a_b\" \"x\" {{ for_each = {for_each} }}\n"
        );
        let ws = parse_hcl(&src, Path::new("test.tf")).unwrap();
        let vars = build_variable_defaults(&ws).unwrap();
        build_resource_dag(&ws, &build_provider_map(&ws), &vars).map(|(g, _)| g.node_count())
    };
    let err = build("try(var.l, toset([]))").unwrap_err();
    assert!(
        format!("{err:#}").contains("must be a map, or set of strings"),
        "{err:#}"
    );
    assert_eq!(build("try(var.s, [])").unwrap(), 1);
    // The first argument fails: the set in the second is used.
    assert_eq!(build("try(var.l[5], toset([\"b\"]))").unwrap(), 1);
    assert!(build("try(var.l[5], var.l)").is_err());
    // `coalesce` unifies a list and a set to a list (`tofu console`: `list(string)`).
    assert!(build("coalesce(var.l, toset([\"b\"]))").is_err());
    // So does a conditional (`tofu console`: `list(string)`).
    assert!(build("true ? var.l : toset([])").is_err());
}

/// A sensitive `for_each` is refused from its value's own mark (design 0003, step 5): marks
/// inside a map are allowed, a set holding a sensitive element is marked, and `nonsensitive`
/// of a set made from a sensitive list is accepted (it was refused before step 5, as OpenTofu
/// does not).
#[test]
fn test_sensitive_for_each_is_decided_from_the_value() {
    let vars = "variable \"l\" {\n  default = [\"a\", \"b\"]\n  sensitive = true\n}\n";
    let build = |for_each: &str| {
        let src = format!("{vars}resource \"a_b\" \"r\" {{ for_each = {for_each} }}\n");
        let ws = parse_hcl(&src, Path::new("test.tf")).unwrap();
        let v = build_variable_defaults(&ws).unwrap();
        let pm = build_provider_map(&ws);
        (
            build_resource_dag(&ws, &pm, &v).map(|(_, n)| n.len()),
            build_destroy_dag(&ws, &pm, &v).map(|(_, n)| n.len()),
        )
    };
    for refused in [
        "toset(var.l)",
        "sensitive({a = 1})",
        "toset([\"x\", var.l[0]])",
    ] {
        let (plan, destroy) = build(refused);
        let e = plan.unwrap_err();
        assert!(
            format!("{e:#}").contains("Invalid for_each argument"),
            "{refused}: {e:#}"
        );
        assert!(!format!("{e:#}").contains("\"a\""), "{refused}: {e:#}");
        destroy.unwrap();
    }
    for taken in ["nonsensitive(toset(var.l))", "{k = var.l}"] {
        let (plan, _) = build(taken);
        plan.unwrap_or_else(|e| panic!("{taken}: {e:#}"));
    }
}
