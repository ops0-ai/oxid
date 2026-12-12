//! Every bundled fixture must evaluate under the fail-closed evaluator
//! (unknowns allowed, errors not), except the ones using unsupported features,
//! which must fail with a clear message instead of evaluating to null.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use oxid::config::loader::load_workspace;
use oxid::dag::resource_graph::{build_resource_dag, DagNode};
use oxid::executor::engine::{
    attributes_to_json, build_variable_defaults, eval_expression, validate_locals, EvalContext,
};

#[test]
fn fixtures_evaluate_without_errors() {
    let mut dirs: Vec<String> = Vec::new();
    for root in ["tests/e2e", "tests/fixtures/tf-json"] {
        for entry in std::fs::read_dir(root).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path.to_string_lossy().to_string());
            }
        }
    }
    dirs.sort();
    let mut failures = Vec::new();
    for dir in &dirs {
        let result = (|| -> anyhow::Result<()> {
            let ws = load_workspace(Path::new(dir))?;
            let vars = build_variable_defaults(&ws)?;
            let (graph, _) = build_resource_dag(&ws, &HashMap::new(), &vars)?;
            let ctx = EvalContext::for_workspace(&ws, vars, Arc::default());
            validate_locals(&ctx)?;
            for node in graph.node_weights() {
                if let DagNode::Resource { config, index, .. }
                | DagNode::DataSource { config, index, .. } = node
                {
                    attributes_to_json(
                        &config.attributes,
                        &ctx.clone().with_index(index.as_ref()),
                    )?;
                }
            }
            for o in &ws.outputs {
                eval_expression(&o.value, &ctx)?;
            }
            Ok(())
        })();
        let expected_error = match dir.rsplit('/').next().unwrap() {
            "modules" => Some("`module.*` references are not supported yet"),
            "multi-provider" => Some("unknown function `md5()`"),
            _ => None,
        };
        match (result, expected_error) {
            (Ok(()), None) => {}
            (Err(e), Some(needle)) if format!("{:#}", e).contains(needle) => {}
            (Err(e), _) => failures.push(format!("{}: {:#}", dir, e)),
            (Ok(()), Some(needle)) => failures.push(format!("{}: expected error {}", dir, needle)),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
