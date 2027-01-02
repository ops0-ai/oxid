//! A `depends_on` on a whole resource, a module call's `depends_on`, and a reference to a
//! whole resource give each dependent instance an edge from every instance of it. Past
//! `FAN_DIRECT` (4096) such edges from one resource, they go through one barrier node of
//! the resource instead: `n` dependents of `m` instances take `n + m` edges, not `n * m`.
//! Below that the graph is built as before, edge for edge. The CLI tests run each case
//! at 64 x 64 (direct edges, as before) and at 65 x 65 (through the barrier) and expect the
//! same: what runs, in what order, what a failure skips, what `-target` selects, and the
//! order of destroys. They use the real hashicorp/null provider (downloaded on first use).

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::process::{Command, Output, Stdio};

use oxid::config::loader::load_workspace;
use oxid::dag::resource_graph::{
    build_graph, data_waits, edges_in, to_dot, BuiltGraph, DependencyEdge, Expansion,
};
use oxid::executor::engine::{build_provider_map, build_variable_defaults};
use petgraph::graph::NodeIndex;

fn oxid(dir: &Path, args: &[&str]) -> Output {
    oxid_env(dir, args, &[])
}

fn oxid_env(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut c = Command::new(env!("CARGO_BIN_EXE_oxid"));
    c.current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .stdin(Stdio::null());
    for (k, v) in env {
        c.env(k, v);
    }
    c.output().unwrap()
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

#[track_caller]
fn ok(o: Output) -> String {
    let t = text(&o);
    assert!(o.status.success(), "command failed ({}):\n{t}", o.status);
    t
}

#[track_caller]
fn fails(o: Output) -> String {
    let t = text(&o);
    assert!(!o.status.success(), "command succeeded:\n{t}");
    t
}

fn write(files: &[(&str, &str)]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    for (name, src) in files {
        let p = dir.path().join(name);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, src).unwrap();
    }
    dir
}

fn graph(files: &[(&str, &str)]) -> BuiltGraph {
    let dir = write(files);
    let ws = load_workspace(dir.path()).unwrap();
    let vars = build_variable_defaults(&ws).unwrap();
    let none = HashMap::new();
    build_graph(
        &ws,
        &build_provider_map(&ws),
        &vars,
        Expansion::Data(&none),
        false,
    )
    .unwrap()
}

fn barriers(g: &BuiltGraph) -> Vec<String> {
    let mut b: Vec<String> = (g.graph.node_weights())
        .filter(|n| n.is_barrier())
        .map(|n| n.address().to_string())
        .collect();
    b.sort();
    b
}

/// Every resource, data source and output before `n`, by address, sorted.
fn before(g: &BuiltGraph, n: NodeIndex) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut stack = vec![n];
    while let Some(x) = stack.pop() {
        for p in g.graph.neighbors_directed(x, petgraph::Direction::Incoming) {
            if seen.insert(p) {
                stack.push(p);
            }
        }
    }
    let mut out: Vec<String> = (seen.into_iter())
        .filter(|&i| !g.graph[i].is_barrier())
        .map(|i| g.graph[i].address().to_string())
        .collect();
    out.sort();
    out
}

fn instances(base: &str, n: usize) -> Vec<String> {
    (0..n).map(|i| format!("{base}[{i}]")).collect()
}

/// Each way of naming a whole resource, at `n` instances each. Its own `depends_on`
/// (`dep`), a reference (`refs`), a data source's `depends_on` (`d`), a module call's
/// `depends_on` (`m`), and `depends_on` on instances (`pick`).
fn every_form(n: usize) -> String {
    format!(
        r#"resource "null_resource" "gate" {{}}
resource "null_resource" "per" {{
  count = {n}
}}
resource "null_resource" "dep" {{
  count      = {n}
  depends_on = [null_resource.gate, null_resource.per]
}}
resource "null_resource" "refs" {{
  count    = {n}
  triggers = {{ ids = join(",", null_resource.per[*].id) }}
}}
resource "null_resource" "pick" {{
  count      = 2
  depends_on = [null_resource.per[0], null_resource.per[1]]
}}
data "null_data_source" "d" {{
  count      = {n}
  inputs     = {{ k = "known" }}
  depends_on = [null_resource.per]
}}
module "m" {{
  source     = "./child"
  count      = {n}
  depends_on = [null_resource.per]
}}
output "o" {{
  value = null_resource.dep[*].id
}}
"#
    )
}

const CHILD: &str = "resource \"null_resource\" \"inner\" {}\n";

/// `oxid graph` of a small configuration naming whole resources in every way, as 2510f97
/// (before barriers for `depends_on`) printed it, byte for byte.
#[test]
fn test_graph_of_a_small_configuration_is_unchanged() {
    let dir = write(&[("main.tf", &every_form(3)), ("child/main.tf", CHILD)]);
    let out = ok(oxid(dir.path(), &["graph"]));
    let expected = r##"digraph resources {
  rankdir=TB;
  node [shape=box, style=filled];

  n0 [label="null_resource.gate\nnull_resource", fillcolor="#a8d8a8"];
  n1 [label="null_resource.per[0]\nnull_resource", fillcolor="#a8d8a8"];
  n2 [label="null_resource.per[1]\nnull_resource", fillcolor="#a8d8a8"];
  n3 [label="null_resource.per[2]\nnull_resource", fillcolor="#a8d8a8"];
  n4 [label="null_resource.dep[0]\nnull_resource", fillcolor="#a8d8a8"];
  n5 [label="null_resource.dep[1]\nnull_resource", fillcolor="#a8d8a8"];
  n6 [label="null_resource.dep[2]\nnull_resource", fillcolor="#a8d8a8"];
  n7 [label="null_resource.refs[0]\nnull_resource", fillcolor="#a8d8a8"];
  n8 [label="null_resource.refs[1]\nnull_resource", fillcolor="#a8d8a8"];
  n9 [label="null_resource.refs[2]\nnull_resource", fillcolor="#a8d8a8"];
  n10 [label="null_resource.pick[0]\nnull_resource", fillcolor="#a8d8a8"];
  n11 [label="null_resource.pick[1]\nnull_resource", fillcolor="#a8d8a8"];
  n12 [label="data.null_data_source.d[0]\nnull_data_source", fillcolor="#a8c8d8"];
  n13 [label="data.null_data_source.d[1]\nnull_data_source", fillcolor="#a8c8d8"];
  n14 [label="data.null_data_source.d[2]\nnull_data_source", fillcolor="#a8c8d8"];
  n15 [label="module.m[0].null_resource.inner\nnull_resource", fillcolor="#a8d8a8"];
  n16 [label="module.m[1].null_resource.inner\nnull_resource", fillcolor="#a8d8a8"];
  n17 [label="module.m[2].null_resource.inner\nnull_resource", fillcolor="#a8d8a8"];
  n18 [label="output.o", fillcolor="#d8d8a8"];

  n0 -> n4 [style=solid];
  n0 -> n5 [style=solid];
  n0 -> n6 [style=solid];
  n1 -> n4 [style=solid];
  n1 -> n5 [style=solid];
  n1 -> n6 [style=solid];
  n2 -> n4 [style=solid];
  n2 -> n5 [style=solid];
  n2 -> n6 [style=solid];
  n3 -> n4 [style=solid];
  n3 -> n5 [style=solid];
  n3 -> n6 [style=solid];
  n1 -> n7 [style=dashed];
  n2 -> n7 [style=dashed];
  n3 -> n7 [style=dashed];
  n1 -> n8 [style=dashed];
  n2 -> n8 [style=dashed];
  n3 -> n8 [style=dashed];
  n1 -> n9 [style=dashed];
  n2 -> n9 [style=dashed];
  n3 -> n9 [style=dashed];
  n1 -> n10 [style=solid];
  n1 -> n11 [style=solid];
  n2 -> n10 [style=solid];
  n2 -> n11 [style=solid];
  n1 -> n12 [style=solid];
  n1 -> n13 [style=solid];
  n1 -> n14 [style=solid];
  n2 -> n12 [style=solid];
  n2 -> n13 [style=solid];
  n2 -> n14 [style=solid];
  n3 -> n12 [style=solid];
  n3 -> n13 [style=solid];
  n3 -> n14 [style=solid];
  n1 -> n15 [style=solid];
  n2 -> n15 [style=solid];
  n3 -> n15 [style=solid];
  n1 -> n16 [style=solid];
  n2 -> n16 [style=solid];
  n3 -> n16 [style=solid];
  n1 -> n17 [style=solid];
  n2 -> n17 [style=solid];
  n3 -> n17 [style=solid];
  n4 -> n18 [style=dashed];
  n5 -> n18 [style=dashed];
  n6 -> n18 [style=dashed];
}

"##;
    assert_eq!(out, expected);
}

/// 64 x 64 `depends_on` is the most edges one resource gets directly: no barrier, every
/// edge in `oxid graph` as before. 65 x 65 goes through one barrier, which it does not show.
#[test]
fn test_barrier_only_past_the_threshold() {
    let config = |n: usize| {
        format!(
            "resource \"null_resource\" \"per\" {{ count = {n} }}\n\
             resource \"null_resource\" \"dep\" {{\n  count = {n}\n  \
             depends_on = [null_resource.per]\n}}\n"
        )
    };
    let g = graph(&[("main.tf", &config(64))]);
    assert!(barriers(&g).is_empty());
    let dot = to_dot(&g.graph);
    let edges: Vec<String> = (0..64)
        .flat_map(|f| (64..128).map(move |t| format!("  n{f} -> n{t} [style=solid];\n")))
        .collect();
    assert!(dot.ends_with(&format!("\n{}}}\n", edges.concat())), "{dot}");

    let g = graph(&[("main.tf", &config(65))]);
    assert_eq!(barriers(&g), ["(null_resource.per)"]);
    assert_eq!(g.graph.edge_count(), 65 + 65);
    let dot = to_dot(&g.graph);
    assert!(!dot.contains("(null_resource.per)"), "{dot}");
    assert_eq!(dot.matches(" -> ").count(), 0, "{dot}");
}

/// Past the threshold every form goes through one barrier per resource (and per module
/// instance), with edges that grow with the instances; what is before each node, the
/// edges as without barriers ([`edges_in`]) and what each data source waits for are as
/// the direct edges give them.
#[test]
fn test_every_form_through_the_barrier_is_the_direct_graph() {
    let n = 70;
    let g = graph(&[("main.tf", &every_form(n)), ("child/main.tf", CHILD)]);
    assert_eq!(barriers(&g), ["(null_resource.per)"]);
    assert!(g.graph.edge_count() < 10 * n, "{}", g.graph.edge_count());
    let node = |a: &str| *g.nodes.get(a).unwrap_or_else(|| panic!("no {a}"));
    let per = instances("null_resource.per", n);
    let mut gate_and_per = per.clone();
    gate_and_per.push("null_resource.gate".into());
    gate_and_per.sort();
    for i in 0..n {
        assert_eq!(
            before(&g, node(&format!("null_resource.dep[{i}]"))),
            gate_and_per
        );
        let mut sorted = per.clone();
        sorted.sort();
        for a in [
            format!("null_resource.refs[{i}]"),
            format!("data.null_data_source.d[{i}]"),
            format!("module.m[{i}].null_resource.inner"),
        ] {
            assert_eq!(before(&g, node(&a)), sorted, "{a}");
        }
    }
    // As direct edges: from each instance, with the kind the barrier's edge has.
    let direct = |a: &str| {
        let mut e: Vec<(String, DependencyEdge)> = (edges_in(&g.graph, node(a)).into_iter())
            .map(|(s, k)| (g.graph[s].address().to_string(), k))
            .collect();
        e.sort();
        e
    };
    let of = |kind: DependencyEdge, list: &[String]| {
        let mut v: Vec<(String, DependencyEdge)> = list.iter().map(|a| (a.clone(), kind)).collect();
        v.sort();
        v
    };
    use DependencyEdge::{DependsOnAncestors, Explicit, Implicit};
    assert_eq!(direct("null_resource.dep[3]"), of(Explicit, &gate_and_per));
    assert_eq!(direct("null_resource.refs[3]"), of(Implicit, &per));
    assert_eq!(direct("data.null_data_source.d[3]"), of(Explicit, &per));
    assert_eq!(
        direct("module.m[3].null_resource.inner"),
        of(DependsOnAncestors, &per)
    );
    assert_eq!(direct("null_resource.pick[1]"), of(Explicit, &per[..2]));
    // Each data source waits for every `per` instance, as a direct `depends_on` gives it.
    let waits = data_waits(&g.graph);
    let mut want: Vec<NodeIndex> = per.iter().map(|a| node(a)).collect();
    want.sort();
    for i in 0..n {
        let d = node(&format!("data.null_data_source.d[{i}]"));
        assert_eq!(*waits[&d], want);
    }
}

/// A data source whose arguments name a whole resource waits for every instance through
/// the barrier, as the direct edges give it; so does one after a module call that closes
/// over it (`DependsOnAncestors`).
#[test]
fn test_data_waits_through_the_barrier() {
    let n = 70;
    let g = graph(&[
        (
            "main.tf",
            &format!(
                r#"resource "null_resource" "per" {{ count = {n} }}
data "null_data_source" "named" {{
  count  = {n}
  inputs = {{ n = length(null_resource.per) }}
}}
module "m" {{
  source = "./child"
  count  = {n}
  n      = length(null_resource.per)
}}
data "null_data_source" "after" {{
  count      = {n}
  inputs     = {{ k = "known" }}
  depends_on = [module.m]
}}
"#
            ),
        ),
        (
            "child/main.tf",
            "variable \"n\" {}\nresource \"null_resource\" \"inner\" {\n  triggers = { n = var.n }\n}\n",
        ),
    ]);
    assert!(barriers(&g).contains(&"(null_resource.per)".to_string()));
    let node = |a: &str| *g.nodes.get(a).unwrap_or_else(|| panic!("no {a}"));
    let waits = data_waits(&g.graph);
    let per: Vec<NodeIndex> = (0..n)
        .map(|i| node(&format!("null_resource.per[{i}]")))
        .collect();
    let mut with_inner = per.clone();
    with_inner.extend((0..n).map(|i| node(&format!("module.m[{i}].null_resource.inner"))));
    with_inner.sort();
    for i in 0..n {
        assert_eq!(
            *waits[&node(&format!("data.null_data_source.named[{i}]"))],
            per
        );
        let after = node(&format!("data.null_data_source.after[{i}]"));
        assert_eq!(*waits[&after], with_inner, "{i}");
    }
}

/// The 8000 x 8000 case of the bug report, smaller: the edges grow with the instances.
#[test]
fn test_depends_on_a_large_resource_grows_linearly() {
    let n = 1500;
    let g = graph(&[(
        "main.tf",
        &format!(
            "resource \"null_resource\" \"gate\" {{}}\n\
             resource \"null_resource\" \"per\" {{ count = {n} }}\n\
             resource \"null_resource\" \"dep\" {{\n  count = {n}\n  \
             depends_on = [null_resource.gate, null_resource.per]\n}}\n\
             resource \"null_resource\" \"refs\" {{\n  count = {n}\n  \
             triggers = {{ n = length(null_resource.per) }}\n}}\n"
        ),
    )]);
    assert!(g.graph.edge_count() < 6 * n, "{}", g.graph.edge_count());
}

/// A project for the CLI tests: `per` and `dep` with `n` instances each, `dep` after
/// `gate` and every `per`; `other` unrelated; `d` reads after every `per`. `k` replaces
/// `per` and `dep`; `fail` makes `per[3]` fail its postcondition.
fn project(n: usize) -> tempfile::TempDir {
    let main = format!(
        r#"terraform {{
  required_providers {{
    null = {{ source = "hashicorp/null", version = "3.2.4" }}
  }}
}}
variable "k" {{ default = "one" }}
variable "fail" {{ default = false }}
resource "null_resource" "gate" {{}}
resource "null_resource" "other" {{}}
resource "null_resource" "per" {{
  count    = {n}
  triggers = {{ k = var.k }}
  lifecycle {{
    postcondition {{
      condition     = var.fail && count.index == 3 ? self.id == "never" : true
      error_message = "per[3] fails"
    }}
  }}
}}
resource "null_resource" "dep" {{
  count      = {n}
  triggers   = {{ k = var.k }}
  depends_on = [null_resource.gate, null_resource.per]
}}
"#
    );
    let dir = write(&[("main.tf", &main)]);
    ok(oxid(dir.path(), &["init"]));
    dir
}

/// The `# <address> ...` headers of a plan, sorted.
fn planned(out: &str) -> Vec<String> {
    let mut v: Vec<String> = out
        .lines()
        .filter_map(|l| l.trim().strip_prefix("# "))
        .filter(|l| l.contains(" will be ") || l.contains(" must be "))
        .map(str::to_string)
        .collect();
    v.sort();
    v
}

fn query(dir: &Path, sql: &str) -> Vec<serde_json::Value> {
    let o = oxid(dir, &["query", sql, "-f", "json"]);
    let stdout = String::from_utf8_lossy(&o.stdout).to_string();
    ok(o);
    match stdout.find('[') {
        Some(start) => serde_json::from_str(stdout[start..].trim()).unwrap(),
        None => Vec::new(),
    }
}

fn in_state(dir: &Path) -> Vec<String> {
    let mut a: Vec<String> = (query(dir, "SELECT address FROM resources").iter())
        .map(|r| r["address"].as_str().unwrap().to_string())
        .collect();
    a.sort();
    a
}

/// `(action, address)` of each change saved to history, in order.
fn history(dir: &Path) -> Vec<(String, String)> {
    let sql = "SELECT address, action FROM resource_history ORDER BY rowid";
    (query(dir, sql).iter())
        .map(|r| {
            let s = |k: &str| r[k].as_str().unwrap().to_string();
            (s("action"), s("address"))
        })
        .collect()
}

/// Every `first` entry (by action and address prefix) of `h` comes before every `then`.
#[track_caller]
fn all_before(h: &[(String, String)], first: (&str, &str), then: (&str, &str)) {
    let at = |(action, prefix): (&str, &str)| -> Vec<usize> {
        (h.iter().enumerate())
            .filter(|(_, (a, x))| a == action && x.starts_with(prefix))
            .map(|(i, _)| i)
            .collect()
    };
    let (f, t) = (at(first), at(then));
    assert!(!f.is_empty() && !t.is_empty(), "{first:?} {then:?}: {h:?}");
    assert!(
        f.iter().max() < t.iter().min(),
        "{first:?} not before {then:?}: {h:?}"
    );
}

/// A failed `per` instance skips every `dep` (each depends on it) and nothing else; no
/// barrier shows in the output, and the same holds with and without it.
#[test]
fn test_failure_skips_only_the_dependents() {
    for n in [64, 65] {
        let dir = project(n);
        let out = fails(oxid_env(
            dir.path(),
            &["apply", "-auto-approve"],
            &[("TF_VAR_fail", "true")],
        ));
        assert!(out.contains("per[3] fails"), "{out}");
        assert!(!out.contains("(null_resource"), "{out}");
        let skipped: Vec<&str> = (out.lines()).filter(|l| l.contains(": Skipped")).collect();
        assert_eq!(skipped.len(), n, "{out}");
        assert!(
            skipped.iter().all(|l| l.starts_with("null_resource.dep[")
                && l.contains("Dependency 'null_resource.per[3]' failed")),
            "{out}"
        );
        let mut want = vec![
            "null_resource.gate".to_string(),
            "null_resource.other".into(),
        ];
        want.extend((0..n).map(|i| format!("null_resource.per[{i}]")));
        want.sort();
        // `per[3]` is created, then fails its postcondition: in state, tainted.
        assert_eq!(in_state(dir.path()), want, "{n}: {out}");
        assert!(
            out.contains(&format!(
                "Apply failed. Resources: {} added, 0 changed, 0 destroyed, 1 failed.",
                n + 1
            )),
            "{n}: {out}"
        );
        // The error after it does not repeat "Apply failed".
        assert!(out.contains("1 resource(s) failed"), "{n}: {out}");
        assert!(!out.contains("Apply failed:"), "{n}: {out}");
    }
}

/// `-target` of one `dep` instance plans it, `gate` and every `per`; of one `per` instance,
/// only it. A saved plan of the first applies just those.
#[test]
fn test_target_selects_the_same() {
    for n in [64, 65] {
        let dir = project(n);
        let created = |a: &str| format!("{a} will be created");
        let out = ok(oxid(dir.path(), &["plan", "-target=null_resource.dep[5]"]));
        let mut want = vec![
            created("null_resource.dep[5]"),
            created("null_resource.gate"),
        ];
        want.extend((0..n).map(|i| created(&format!("null_resource.per[{i}]"))));
        want.sort();
        assert_eq!(planned(&out), want, "{n}: {out}");
        let out = ok(oxid(dir.path(), &["plan", "-target=null_resource.per[2]"]));
        assert_eq!(
            planned(&out),
            [created("null_resource.per[2]")],
            "{n}: {out}"
        );
        ok(oxid(
            dir.path(),
            &["plan", "-target=null_resource.dep[5]", "-out=t.plan"],
        ));
        let out = ok(oxid(dir.path(), &["apply", "t.plan"]));
        assert!(
            out.contains(&format!("{} added, 0 changed, 0 destroyed", n + 2)),
            "{out}"
        );
        assert!(!out.contains("(null_resource"), "{out}");
    }
}

/// Destroys go in the reverse of the dependency order: every `dep` before any `per` and
/// `gate`. A delete-then-create replacement of both destroys every `dep` before any `per`
/// and creates every `per` before any `dep`.
#[test]
fn test_destroy_order_is_the_same() {
    for n in [64, 65] {
        let dir = project(n);
        ok(oxid(dir.path(), &["apply", "-auto-approve"]));
        let out = ok(oxid_env(
            dir.path(),
            &["apply", "-auto-approve"],
            &[("TF_VAR_k", "two")],
        ));
        assert!(
            out.contains(&format!("{} added, 0 changed, {} destroyed", 2 * n, 2 * n)),
            "{out}"
        );
        assert!(!out.contains("(null_resource"), "{out}");
        let h = history(dir.path());
        let dep = "null_resource.dep[";
        let per = "null_resource.per[";
        all_before(&h, ("replace-destroy", dep), ("replace-destroy", per));
        all_before(&h, ("replace-create", per), ("replace-create", dep));

        let out = ok(oxid(dir.path(), &["destroy", "-auto-approve"]));
        assert!(!out.contains("(null_resource"), "{out}");
        assert!(in_state(dir.path()).is_empty(), "{out}");
        let h = history(dir.path());
        let gone = (h.iter().rev())
            .find(|(_, a)| a.starts_with(dep))
            .map(|(action, _)| action.clone())
            .unwrap();
        all_before(&h, (&gone, dep), (&gone, per));
        all_before(&h, (&gone, dep), (&gone, "null_resource.gate"));
    }
}

/// A stop (Ctrl-C) after every `per` instance has run skips each `dep` as without the
/// barrier: the barrier completes, each `dep` is not started, and the walk ends. A failure
/// skips only what is after the failed instance. Neither reports the barrier.
#[tokio::test]
async fn test_walk_stops_and_skips_through_the_barrier() {
    use oxid::dag::walker::{DagWalker, NodeExecutor, NodeStatus, WalkMode};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    let config = |n: usize| {
        format!(
            "resource \"null_resource\" \"per\" {{ count = {n} }}\n\
             resource \"null_resource\" \"other\" {{}}\n\
             resource \"null_resource\" \"dep\" {{\n  count = {n}\n  \
             depends_on = [null_resource.per]\n}}\n"
        )
    };
    // Failure first: `per[3]` fails.
    for n in [64, 65] {
        let g = graph(&[("main.tf", &config(n))]);
        assert_eq!(barriers(&g).len(), usize::from(n == 65));
        let exec: NodeExecutor = Box::new(move |_, node| {
            let fail = node.address() == "null_resource.per[3]";
            Box::pin(async move {
                match fail {
                    true => Err(anyhow::anyhow!("per[3] fails")),
                    false => Ok(None),
                }
            })
        });
        let results = DagWalker::new(4)
            .walk(&g.graph, Arc::new(exec), WalkMode::Apply)
            .await
            .unwrap();
        assert_eq!(results.len(), 2 * n + 1);
        for r in &results {
            let want = match r.address.as_str() {
                "null_resource.per[3]" => NodeStatus::Failed("per[3] fails".into()),
                a if a.starts_with("null_resource.dep[") => {
                    NodeStatus::Skipped("Dependency 'null_resource.per[3]' failed".into())
                }
                _ => NodeStatus::Succeeded,
            };
            assert_eq!(r.status, want, "{n}: {}", r.address);
        }
    }
    // Then the stop, last and once: it is global to this process and stays set.
    for n in [65] {
        let g = graph(&[("main.tf", &config(n))]);
        let ran = Arc::new(AtomicUsize::new(0));
        let r = Arc::clone(&ran);
        let barrier_ran = Arc::new(AtomicUsize::new(0));
        let b = Arc::clone(&barrier_ran);
        let exec: NodeExecutor = Box::new(move |_, node| {
            let r = Arc::clone(&r);
            if node.is_barrier() {
                b.fetch_add(1, Ordering::SeqCst);
            }
            Box::pin(async move {
                if node.address().starts_with("null_resource.per[")
                    && r.fetch_add(1, Ordering::SeqCst) + 1 == n
                {
                    oxid::state::lock::request_stop();
                }
                Ok(None)
            })
        });
        let walker = DagWalker::new(1);
        let walk = walker.walk(&g.graph, Arc::new(exec), WalkMode::Apply);
        let results = tokio::time::timeout(std::time::Duration::from_secs(30), walk)
            .await
            .expect("the walk ends")
            .unwrap();
        assert_eq!(ran.load(Ordering::SeqCst), n);
        // The barrier ran after the stop (else each `dep` would be skipped through it, with a
        // `Skipped` line each, where direct edges give none).
        assert_eq!(barrier_ran.load(Ordering::SeqCst), 1);
        assert_eq!(results.len(), 2 * n + 1);
        for r in results
            .iter()
            .filter(|r| r.address.starts_with("null_resource.dep["))
        {
            let stopping = NodeStatus::Skipped("not started: the run is stopping".into());
            assert_eq!(r.status, stopping, "{n}: {}", r.address);
        }
        assert!(!results.iter().any(|r| r.address.starts_with('(')));
    }
}

/// A reference to a whole resource, resolved once for every instance past the threshold,
/// gives each instance the edges it gives without that: alongside a single-instance
/// resource, and with `count.index` (resolved per instance).
#[test]
fn test_whole_resource_references_resolved_once() {
    let config = |n: usize| {
        format!(
            r#"resource "null_resource" "gate" {{}}
resource "null_resource" "per" {{ count = {n} }}
resource "null_resource" "refs" {{
  count    = {n}
  triggers = {{ a = length(null_resource.per), g = null_resource.gate.id }}
}}
resource "null_resource" "idx" {{
  count    = {n}
  triggers = {{ a = length(null_resource.per), b = null_resource.per[count.index].id }}
}}
data "null_data_source" "d" {{
  count  = {n}
  inputs = {{ n = length(null_resource.per), g = null_resource.gate.id }}
}}
"#
        )
    };
    // Three dependents of `per`: 36 x 36 each is direct (3 x 1296 edges), 70 x 70 is not.
    for n in [36, 70] {
        let g = graph(&[("main.tf", &config(n))]);
        assert_eq!(barriers(&g).len(), usize::from(n == 70));
        let node = |a: &str| *g.nodes.get(a).unwrap_or_else(|| panic!("no {a}"));
        let mut gate_and_per = instances("null_resource.per", n);
        gate_and_per.push("null_resource.gate".into());
        gate_and_per.sort();
        let waits = data_waits(&g.graph);
        let mut want: Vec<NodeIndex> = gate_and_per.iter().map(|a| node(a)).collect();
        want.sort();
        for i in 0..n {
            for a in ["refs", "idx"] {
                let a = format!("null_resource.{a}[{i}]");
                let mut e: Vec<String> = (edges_in(&g.graph, node(&a)).into_iter())
                    .map(|(s, k)| {
                        assert_eq!(k, DependencyEdge::Implicit);
                        g.graph[s].address().to_string()
                    })
                    .collect();
                // `idx[i]` names `per[i]` twice: the barrier stands for both edges.
                e.sort();
                e.dedup();
                let mut expected = instances("null_resource.per", n);
                if a.starts_with("null_resource.refs") {
                    expected.push("null_resource.gate".into());
                }
                expected.sort();
                assert_eq!(e, expected, "{n}: {a}");
            }
            let d = node(&format!("data.null_data_source.d[{i}]"));
            assert_eq!(before(&g, d), gate_and_per);
            assert_eq!(*waits[&d], want, "{n}: {i}");
        }
    }
}

/// `per` and `dep` as in `project`: `k` replaces `per` alone, `k_dep` `dep` alone, `all`
/// both; with `cbd`, both are `create_before_destroy`.
fn project_dep(n: usize, cbd: bool) -> tempfile::TempDir {
    let main = format!(
        r#"terraform {{
  required_providers {{
    null = {{ source = "hashicorp/null", version = "3.2.4" }}
  }}
}}
variable "k" {{ default = "one" }}
variable "k_dep" {{ default = "one" }}
variable "all" {{ default = "one" }}
variable "fail" {{ default = false }}
resource "null_resource" "gate" {{}}
resource "null_resource" "per" {{
  count    = {n}
  triggers = {{ k = var.k, all = var.all }}
  lifecycle {{
    create_before_destroy = {cbd}
    postcondition {{
      condition     = var.fail && count.index == 3 ? self.id == "never" : true
      error_message = "per[3] fails"
    }}
  }}
}}
resource "null_resource" "dep" {{
  count      = {n}
  triggers   = {{ k = var.k_dep, all = var.all }}
  depends_on = [null_resource.gate, null_resource.per]
  lifecycle {{
    create_before_destroy = {cbd}
  }}
}}
"#
    );
    let dir = write(&[("main.tf", &main)]);
    ok(oxid(dir.path(), &["init"]));
    dir
}

/// Re-applying a change to `dep` alone checks every `per` it reads, as without the
/// barrier: it applies, and a saved plan whose `per` another run replaced since is
/// refused, naming a `per` read by a `dep`.
#[test]
fn test_reapply_checks_what_it_reads() {
    for n in [64, 65] {
        let dir = project_dep(n, false);
        ok(oxid(dir.path(), &["apply", "-auto-approve"]));
        let two = [("TF_VAR_k_dep", "two")];
        let out = ok(oxid_env(dir.path(), &["apply", "-auto-approve"], &two));
        assert!(
            out.contains(&format!("{n} added, 0 changed, {n} destroyed")),
            "{n}: {out}"
        );
        let three = [("TF_VAR_k_dep", "three")];
        ok(oxid_env(dir.path(), &["plan", "-out=t.plan"], &three));
        // Another run replaces every `per`, and no `dep`.
        let out = ok(oxid_env(
            dir.path(),
            &["apply", "-auto-approve"],
            &[("TF_VAR_k", "two"), ("TF_VAR_k_dep", "two")],
        ));
        assert!(
            out.contains(&format!("{n} added, 0 changed, {n} destroyed")),
            "{n}: {out}"
        );
        let out = fails(oxid_env(dir.path(), &["apply", "t.plan"], &three));
        assert!(out.contains("(read by null_resource.dep["), "{n}: {out}");
        assert!(
            out.contains("changed in state after this plan was made"),
            "{n}: {out}"
        );
        assert!(!out.contains("(null_resource"), "{n}: {out}");
    }
}

/// A replacement of both `per` and `dep`: delete-then-create destroys every `dep` before
/// any `per` (`add_destroy_first`), create-before-destroy creates every `per` before any
/// `dep` and destroys every old `dep` before any old `per` (`add_deposed`); a failed `per`
/// skips the same, as without the barrier.
#[test]
fn test_replacement_order_and_skips_are_the_same() {
    for cbd in [false, true] {
        for n in [64, 65] {
            let dir = project_dep(n, cbd);
            ok(oxid(dir.path(), &["apply", "-auto-approve"]));
            let out = ok(oxid_env(
                dir.path(),
                &["apply", "-auto-approve"],
                &[("TF_VAR_all", "two")],
            ));
            assert!(
                out.contains(&format!("{} added, 0 changed, {} destroyed", 2 * n, 2 * n)),
                "{cbd} {n}: {out}"
            );
            assert!(!out.contains("(null_resource"), "{out}");
            let h = history(dir.path());
            let (dep, per) = ("null_resource.dep[", "null_resource.per[");
            all_before(&h, ("replace-create", per), ("replace-create", dep));
            all_before(&h, ("replace-destroy", dep), ("replace-destroy", per));
            match cbd {
                // Each `dep` is gone before any `per` is replaced.
                false => all_before(&h, ("replace-destroy", dep), ("replace-create", per)),
                // Old objects go after every new one.
                true => all_before(&h, ("replace-create", dep), ("replace-destroy", per)),
            }

            let out = fails(oxid_env(
                dir.path(),
                &["apply", "-auto-approve"],
                &[("TF_VAR_all", "three"), ("TF_VAR_fail", "true")],
            ));
            assert!(out.contains("per[3] fails"), "{out}");
            assert!(!out.contains("(null_resource"), "{out}");
            let mut skipped: Vec<String> = (out.lines())
                .filter(|l| l.contains(": Skipped"))
                .map(|l| l.split(": Skipped").next().unwrap().to_string())
                .collect();
            skipped.sort();
            // Each `dep` after the failed `per[3]`; create-before-destroy, every old `dep`
            // after its `dep`, and every old `per` after those.
            let mut want = instances("null_resource.dep", n);
            if cbd {
                let old = |a: &String| format!("{a} (deposed object)");
                want.extend(instances("null_resource.dep", n).iter().map(old));
                want.extend(instances("null_resource.per", n).iter().map(old));
            }
            want.sort();
            assert_eq!(skipped, want, "{cbd} {n}: {out}");
        }
    }
}
