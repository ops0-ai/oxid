//! Every bundled fixture must evaluate under the fail-closed evaluator
//! (unknowns allowed, errors not), except `tf-json/modules`, whose modules are absent, which
//! must fail with a clear message instead of evaluating to null.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use oxid::config::loader::load_workspace;
use oxid::dag::resource_graph::{build_graph, DagNode, Expansion};
use oxid::executor::engine::{
    attributes_to_json, build_provider_map, build_variable_defaults, eval_expression,
    validate_locals, EvalContext,
};

#[test]
fn fixtures_evaluate_without_errors() {
    let mut dirs: Vec<String> = Vec::new();
    for root in ["tests/e2e", "tests/fixtures/tf-json"] {
        for entry in std::fs::read_dir(root).unwrap() {
            let path = entry.unwrap().path();
            // `tests/e2e/live` holds only cloud configurations in subdirectories.
            if path.is_dir() && oxid::config::loader::has_config(&path) {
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
            let providers = build_provider_map(&ws);
            let built = build_graph(
                &ws,
                &providers,
                &vars,
                Expansion::Data(&HashMap::new()),
                false,
            )?;
            let ctx = EvalContext::for_workspace(&ws, vars, Arc::default());
            validate_locals(&ctx)?;
            for node in built.graph.node_weights() {
                if let DagNode::Resource {
                    config,
                    index,
                    module,
                    ..
                }
                | DagNode::DataSource {
                    config,
                    index,
                    module,
                    ..
                } = node
                {
                    // In its module instance's scope.
                    let scope = built.scopes[module].clone();
                    let ctx = ctx.clone().with_scope(scope).with_index(index.as_ref());
                    attributes_to_json(&config.attributes, &ctx)?;
                }
            }
            for o in &ws.outputs {
                eval_expression(&o.value, &ctx)?;
            }
            Ok(())
        })();
        let name = Path::new(dir).file_name().unwrap().to_string_lossy();
        let expected_error = match name.as_ref() {
            "modules" => Some("no module directory"),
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
