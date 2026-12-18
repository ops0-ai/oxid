use petgraph::graph::DiGraph;

use super::resource_graph::dot_escape;

/// Convert the module dependency graph to DOT format for visualization.
pub fn to_dot(graph: &DiGraph<String, ()>) -> String {
    let mut lines = Vec::new();
    lines.push("digraph oxid {".to_string());
    lines.push("    rankdir=TB;".to_string());
    lines.push("    node [shape=box, style=filled, fillcolor=lightblue];".to_string());

    for idx in graph.node_indices() {
        let name = dot_escape(&graph[idx]);
        lines.push(format!("    \"{name}\" [label=\"{name}\"];"));
    }

    for edge in graph.edge_indices() {
        let (from, to) = graph.edge_endpoints(edge).unwrap();
        lines.push(format!(
            "    \"{}\" -> \"{}\";",
            dot_escape(&graph[from]),
            dot_escape(&graph[to])
        ));
    }

    lines.push("}".to_string());
    lines.join("\n")
}
