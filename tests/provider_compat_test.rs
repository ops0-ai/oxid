//! Provider compatibility: source resolution, schema-driven type conversion, the proposed
//! new state sent to PlanResourceChange, block normalization and one-run-per-node walking.

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use oxid::dag::resource_graph::{build_resource_dag, resolve_provider_source};
use oxid::dag::walker::{DagWalker, NodeExecutor, NodeStatus, WalkMode};
use oxid::executor::engine::{build_full_resource_config, build_provider_map, proposed_state};
use oxid::executor::objchange::{normalize_blocks, proposed_new};
use oxid::hcl::parser::parse_hcl;
use oxid::provider::registry::RegistryClient;
use serde_json::{json, Value};

fn parse(src: &str) -> oxid::config::types::WorkspaceConfig {
    let mut ws = parse_hcl(src, Path::new("main.tf")).unwrap();
    ws.resolve_provider_sources();
    ws
}

// ─── Source resolution ─────────────────────────────────────────────────────

#[test]
fn provider_block_takes_source_and_version_from_required_providers() {
    let ws = parse(
        r#"terraform {
  required_providers {
    shell  = { source = "scottwinkler/shell", version = "1.7.10" }
    docker = { source = "registry.opentofu.org/kreuzwerker/docker" }
    aws    = "~> 6.0"
  }
}
provider "shell" {}
provider "docker" {}
provider "aws" { alias = "west" }
provider "random" {}
resource "shell_script" "s" {}
resource "docker_network" "n" {}"#,
    );
    let by_name = |n: &str| ws.providers.iter().find(|p| p.name == n).unwrap();
    assert_eq!(by_name("shell").source, "scottwinkler/shell");
    assert_eq!(
        by_name("shell").version_constraint.as_deref(),
        Some("1.7.10")
    );
    assert_eq!(
        by_name("docker").source,
        "registry.opentofu.org/kreuzwerker/docker"
    );
    // Legacy `name = "constraint"` form: version only, hashicorp namespace
    assert_eq!(by_name("aws").source, "hashicorp/aws");
    assert_eq!(by_name("aws").version_constraint.as_deref(), Some("~> 6.0"));
    assert_eq!(by_name("aws").alias.as_deref(), Some("west"));
    // No required_providers entry: hashicorp default
    assert_eq!(by_name("random").source, "hashicorp/random");

    let map = build_provider_map(&ws);
    assert_eq!(
        resolve_provider_source(&ws.resources[0], &map),
        "scottwinkler/shell"
    );
    assert_eq!(
        resolve_provider_source(&ws.resources[1], &map),
        "registry.opentofu.org/kreuzwerker/docker"
    );
}

#[test]
fn source_forms_parse_with_or_without_host() {
    for (src, ns, ty) in [
        ("scottwinkler/shell", "scottwinkler", "shell"),
        (
            "registry.terraform.io/kreuzwerker/docker",
            "kreuzwerker",
            "docker",
        ),
        (
            "registry.opentofu.org/hashicorp/random",
            "hashicorp",
            "random",
        ),
    ] {
        let (n, t) = RegistryClient::parse_source(src).unwrap();
        assert_eq!((n.as_str(), t.as_str()), (ns, ty), "{}", src);
    }
    assert!(RegistryClient::parse_source("a/b/c/d").is_err());
}

// ─── Schema-driven type conversion ─────────────────────────────────────────

#[test]
fn config_values_convert_to_schema_primitive_types() {
    // aws provider 6.x declares skip_metadata_api_check as a string
    let schema = json!({"block": {"attributes": [
        {"name": "skip_metadata_api_check", "type": "string", "optional": true},
        {"name": "max_retries", "type": "number", "optional": true},
        {"name": "insecure", "type": "bool", "optional": true},
        {"name": "ports", "type": ["list", "string"], "optional": true}
    ]}});
    let cfg = json!({
        "skip_metadata_api_check": true,
        "max_retries": "5",
        "insecure": "false",
        "ports": [80, 443]
    });
    assert_eq!(
        build_full_resource_config(&cfg, &schema),
        json!({
            "skip_metadata_api_check": "true",
            "max_retries": 5,
            "insecure": false,
            "ports": ["80", "443"]
        })
    );
}

// ─── Proposed new state ────────────────────────────────────────────────────

fn block_schema() -> Value {
    json!({
        "attributes": [
            {"name": "name", "type": "string", "required": true},
            {"name": "id", "type": "string", "computed": true},
            {"name": "rfc3339", "type": "string", "optional": true, "computed": true},
            {"name": "tags", "type": ["map", "string"], "optional": true}
        ],
        "block_types": [
            {"type_name": "rule", "nesting": 2, "block": {"attributes": [
                {"name": "port", "type": "number", "required": true},
                {"name": "arn", "type": "string", "computed": true}
            ]}},
            {"type_name": "port", "nesting": 3, "block": {"attributes": [
                {"name": "internal", "type": "number", "required": true},
                {"name": "ip", "type": "string", "optional": true, "computed": true}
            ]}},
            {"type_name": "env", "nesting": 4, "block": {"attributes": [
                {"name": "v", "type": "string", "optional": true},
                {"name": "h", "type": "string", "computed": true}
            ]}},
            {"type_name": "single", "nesting": 1, "block": {"attributes": [
                {"name": "x", "type": "string", "optional": true},
                {"name": "y", "type": "string", "computed": true}
            ]}}
        ]
    })
}

#[test]
fn computed_attributes_left_null_keep_their_prior_value() {
    let prior = json!({
        "name": "a", "id": "i-1", "rfc3339": "2026-01-01T00:00:00Z", "tags": {"k": "v"},
        "rule": [{"port": 80, "arn": "arn:1"}, {"port": 81, "arn": "arn:2"}],
        "port": [{"internal": 1, "ip": "1.1.1.1"}, {"internal": 2, "ip": "2.2.2.2"}],
        "env": {"a": {"v": "x", "h": "hash"}},
        "single": {"x": "s", "y": "computed"}
    });
    let config = json!({
        "name": "b", "id": null, "rfc3339": null, "tags": null,
        "rule": [{"port": 80, "arn": null}, {"port": 82, "arn": null}],
        "port": [{"internal": 2, "ip": null}, {"internal": 3, "ip": null}],
        "env": {"a": {"v": "x", "h": null}, "b": {"v": "y", "h": null}},
        "single": {"x": "s", "y": null}
    });
    assert_eq!(
        proposed_new(&block_schema(), &prior, &config),
        json!({
            // config wins for non-computed (including a removed optional map)
            "name": "b", "id": "i-1", "rfc3339": "2026-01-01T00:00:00Z", "tags": null,
            // lists pair by index
            "rule": [{"port": 80, "arn": "arn:1"}, {"port": 82, "arn": "arn:2"}],
            // sets pair by configured values; new elements stay as configured
            "port": [{"internal": 2, "ip": "2.2.2.2"}, {"internal": 3, "ip": null}],
            // maps pair by key
            "env": {"a": {"v": "x", "h": "hash"}, "b": {"v": "y", "h": null}},
            "single": {"x": "s", "y": "computed"}
        })
    );
}

#[test]
fn configured_value_overrides_computed_prior() {
    let prior = json!({"name": "a", "id": "i-1", "rfc3339": "old"});
    let config = json!({"name": "a", "id": null, "rfc3339": "new"});
    let p = proposed_new(&block_schema(), &prior, &config);
    assert_eq!(p["rfc3339"], json!("new"));
    assert_eq!(p["id"], json!("i-1"));
}

#[test]
fn create_proposes_the_config_and_ignore_changes_still_applies() {
    let config = json!({"name": "a", "id": null});
    assert_eq!(proposed_new(&block_schema(), &Value::Null, &config), config);

    let schema = json!({"block": block_schema()});
    let prior = json!({"name": "old", "id": "i-1", "tags": {"k": "v"}});
    let config = json!({"name": "new", "id": null, "tags": {"k": "w"}});
    let p = proposed_state(Some(&schema), &prior, &config, &["tags".to_string()]);
    assert_eq!(p, json!({"name": "new", "id": "i-1", "tags": {"k": "v"}}));
    // Without a schema the config is proposed unchanged
    assert_eq!(proposed_state(None, &prior, &config, &[]), config);
}

// ─── Block normalization ───────────────────────────────────────────────────

#[test]
fn null_collection_blocks_normalize_to_empty() {
    let v = json!({
        "name": "a", "rule": null, "port": null, "env": null, "single": null,
        "tags": null
    });
    assert_eq!(
        normalize_blocks(&block_schema(), v),
        json!({
            "name": "a", "rule": [], "port": [], "env": {}, "single": null,
            "tags": null
        })
    );
    // Recurses into nested blocks
    let schema = json!({"block_types": [{"type_name": "outer", "nesting": 2,
        "block": {"block_types": [{"type_name": "inner", "nesting": 3, "block": {}}]}}]});
    assert_eq!(
        normalize_blocks(&schema, json!({"outer": [{"inner": null}]})),
        json!({"outer": [{"inner": []}]})
    );
}

#[test]
fn null_blocks_in_stored_state_pad_to_empty() {
    let schema = json!({"block": block_schema()});
    let padded = build_full_resource_config(&json!({"name": "a", "rule": null}), &schema);
    assert_eq!(padded["rule"], json!([]));
    assert_eq!(padded["env"], json!({}));
    assert_eq!(padded["single"], Value::Null);
}

// ─── Walker ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn node_with_several_edges_to_one_dependency_runs_once() {
    let ws = parse(
        r#"resource "a_b" "dep" { count = 2 }
resource "a_b" "x" {
  one   = a_b.dep[0].id
  again = a_b.dep[0].id
  all   = a_b.dep[*].id
}"#,
    );
    let (graph, _) = build_resource_dag(&ws, &HashMap::new(), &HashMap::new()).unwrap();
    let runs: Arc<std::sync::Mutex<HashMap<String, usize>>> = Arc::default();
    let total = Arc::new(AtomicUsize::new(0));
    let (r, t) = (Arc::clone(&runs), Arc::clone(&total));
    let exec: NodeExecutor = Box::new(move |_, node| {
        *r.lock()
            .unwrap()
            .entry(node.address().to_string())
            .or_default() += 1;
        t.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(None) })
    });
    let results = DagWalker::new(4)
        .walk(&graph, Arc::new(exec), WalkMode::Apply)
        .await
        .unwrap();
    assert_eq!(total.load(Ordering::SeqCst), graph.node_count());
    assert!(runs.lock().unwrap().values().all(|&n| n == 1), "{:?}", runs);
    assert!(results.iter().all(|r| r.status == NodeStatus::Succeeded));
}
