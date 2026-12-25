//! Parallel plan, provider aliases and the on-disk schema cache, against the real
//! hashicorp/null and hashicorp/random providers (downloaded and verified on first use,
//! so these tests need network access).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use oxid::executor::engine::{PlanOptions, PlanSummary, ResourceEngine};
use oxid::hcl::parser::parse_hcl;
use oxid::provider::manager::{instance_source, split_instance, ProviderManager};
use oxid::state::backend::StateBackend;
use oxid::state::models::RunProvenance;
use oxid::state::sqlite::SqliteBackend;

/// A run's provenance with only `holder` and `agent_id`, as runs were recorded before 0.9.
fn prov(holder: &str, agent_id: Option<&str>) -> RunProvenance {
    RunProvenance {
        holder: holder.into(),
        agent_id: agent_id.map(String::from),
        ..Default::default()
    }
}

const CONFIG: &str = r#"
terraform {
  required_providers {
    null   = { source = "hashicorp/null", version = "3.2.4" }
    random = { source = "hashicorp/random", version = "3.7.2" }
  }
}

provider "random" {}
provider "random" { alias = "b" }

resource "random_pet" "root" {}

resource "null_resource" "c0" { triggers = { prev = random_pet.root.id } }
resource "null_resource" "c1" { triggers = { prev = null_resource.c0.id } }
resource "null_resource" "c2" { triggers = { prev = null_resource.c1.id } }

resource "random_id" "cnt" {
  count       = 4
  byte_length = 4
  keepers     = { pet = random_pet.root.id }
}

resource "null_resource" "each" {
  for_each = { a = 1, b = 2, c = 3 }
  triggers = { id = random_id.cnt[0].hex, key = each.key }
}

resource "random_pet" "aliased" {
  provider = random.b
  prefix   = random_pet.root.id
}

resource "random_pet" "independent" {
  count = 8
}

output "tail" { value = null_resource.c2.id }
"#;

fn workspace() -> oxid::config::types::WorkspaceConfig {
    let mut ws = parse_hcl(CONFIG, Path::new("main.tf")).unwrap();
    ws.resolve_provider_sources();
    ws
}

fn manager(dir: &Path) -> Arc<ProviderManager> {
    Arc::new(ProviderManager::new(dir.join("providers")).with_lock_file(dir.join("lock.hcl")))
}

/// The plan as JSON, so two plans compare field by field.
async fn plan(
    pm: &Arc<ProviderManager>,
    parallelism: usize,
    backend: &dyn StateBackend,
    ws_id: &str,
    refresh: bool,
    destroy: bool,
) -> serde_json::Value {
    let plan: PlanSummary = ResourceEngine::new(Arc::clone(pm), parallelism)
        .plan(
            &workspace(),
            backend,
            ws_id,
            &PlanOptions {
                refresh,
                destroy,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let mut v = serde_json::to_value(&plan).unwrap();
    // When each plan started.
    v.as_object_mut().unwrap().remove("plan_timestamp");
    v
}

fn schema_cache_files(dir: &Path) -> Vec<PathBuf> {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, out);
            } else if path
                .file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with(".oxid-schema-"))
            {
                out.push(path);
            }
        }
    }
    let mut out = Vec::new();
    walk(dir, &mut out);
    out
}

#[tokio::test]
async fn plan_is_identical_at_any_parallelism() {
    let dir = tempfile::tempdir().unwrap();
    let pm = manager(dir.path());
    let backend: Arc<dyn StateBackend> = Arc::new(SqliteBackend::open_memory().unwrap());
    backend.initialize().await.unwrap();
    let ws_id = backend.create_workspace("default").await.unwrap();

    // Empty state: everything is a create
    let serial = plan(&pm, 1, &*backend, &ws_id, true, false).await;
    assert_eq!(serial, plan(&pm, 10, &*backend, &ws_id, true, false).await);
    assert_eq!(serial["creates"], 20);
    let addresses: Vec<&str> = serial["changes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["address"].as_str().unwrap())
        .collect();
    // Dependencies come first
    let pos = |a: &str| addresses.iter().position(|x| *x == a).unwrap();
    assert!(pos("random_pet.root") < pos("null_resource.c0"));
    assert!(pos("null_resource.c1") < pos("null_resource.c2"));
    assert!(pos("random_id.cnt[0]") < pos("null_resource.each[\"a\"]"));

    // Aliased resources use their own provider instance
    let aliased = serial["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["address"] == "random_pet.aliased")
        .unwrap();
    assert_eq!(aliased["provider_source"], "hashicorp/random.b");

    // Apply, then no-op plans (refresh on and off) and destroy plans must match too
    let engine = ResourceEngine::new(Arc::clone(&pm), 10);
    let to_apply = engine
        .plan(&workspace(), &*backend, &ws_id, &PlanOptions::default())
        .await
        .unwrap();
    // A run's writes are fenced by this process's locks, as the CLI holds them.
    backend
        .acquire_locks(
            &ws_id,
            &[oxid::state::models::WORKSPACE_LOCK_ADDRESS.to_string()],
            oxid::state::lock::process_holder(),
            0,
        )
        .await
        .unwrap();
    let apply_run = backend
        .start_run(&ws_id, "apply", 20, &prov("test", None))
        .await
        .unwrap();
    let applied = engine
        .apply(
            &workspace(),
            Arc::clone(&backend),
            &ws_id,
            &to_apply,
            Some(&apply_run),
            || {},
        )
        .await
        .unwrap();
    assert_eq!((applied.added, applied.failed), (20, 0));

    for (refresh, destroy) in [(true, false), (false, false), (true, true)] {
        let serial = plan(&pm, 1, &*backend, &ws_id, refresh, destroy).await;
        assert_eq!(
            serial,
            plan(&pm, 10, &*backend, &ws_id, refresh, destroy).await,
            "refresh={refresh} destroy={destroy}"
        );
        if destroy {
            assert_eq!(serial["deletes"], 20);
        } else {
            assert_eq!(serial["no_ops"], 20, "refresh={refresh}: {serial}");
        }
    }

    let destroy_run = backend
        .start_run(&ws_id, "destroy", 20, &prov("test", None))
        .await
        .unwrap();
    let destroyed = engine
        .destroy(
            &workspace(),
            Arc::clone(&backend),
            &ws_id,
            &[],
            Some(&destroy_run),
            None,
        )
        .await
        .unwrap();
    assert_eq!((destroyed.destroyed, destroyed.failed), (20, 0));
    pm.stop_all().await.unwrap();

    // History rows and per-resource results link to their run.
    let rows = backend
        .query_raw(
            "SELECT h.action AS action, h.run_id AS run, COUNT(*) AS n,
                    SUM(r.status = 'succeeded') AS ok
             FROM resource_history h
             LEFT JOIN run_resources r ON r.run_id = h.run_id AND r.resource_address = h.address
             GROUP BY h.action, h.run_id ORDER BY h.action",
        )
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![
            serde_json::json!({"action": "create", "run": apply_run, "n": 20, "ok": 20}),
            serde_json::json!({"action": "delete", "run": destroy_run, "n": 20, "ok": 20}),
        ]
    );

    // Both framework providers allow a cached schema: one cache file each
    let caches = schema_cache_files(&dir.path().join("providers"));
    assert_eq!(caches.len(), 2, "{caches:?}");

    // A fresh manager plans from the cache; a corrupt cache is a miss, not an error
    let fresh = manager(dir.path());
    assert_eq!(
        plan(&fresh, 10, &*backend, &ws_id, true, false).await["creates"],
        20
    );
    fresh.stop_all().await.unwrap();
    for cache in &caches {
        let mut bytes = std::fs::read(cache).unwrap();
        let len = bytes.len();
        bytes.truncate(len / 2);
        bytes.extend_from_slice(b"garbage");
        std::fs::write(cache, bytes).unwrap();
    }
    let fresh = manager(dir.path());
    assert_eq!(
        plan(&fresh, 10, &*backend, &ws_id, true, false).await["creates"],
        20
    );
    fresh.stop_all().await.unwrap();
}

#[tokio::test]
async fn undeclared_alias_fails_the_plan() {
    let dir = tempfile::tempdir().unwrap();
    let pm = manager(dir.path());
    let backend = SqliteBackend::open_memory().unwrap();
    backend.initialize().await.unwrap();
    let ws_id = backend.create_workspace("default").await.unwrap();
    // Applies and destroys write under this process's locks.
    let all = [oxid::state::models::WORKSPACE_LOCK_ADDRESS.to_string()];
    let holder = oxid::state::lock::process_holder();
    backend
        .acquire_locks(&ws_id, &all, holder, 0)
        .await
        .unwrap();
    let mut ws = parse_hcl(
        r#"resource "random_pet" "p" { provider = random.nope }"#,
        Path::new("main.tf"),
    )
    .unwrap();
    ws.resolve_provider_sources();
    let err = ResourceEngine::new(pm, 10)
        .plan(&ws, &backend, &ws_id, &PlanOptions::default())
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("provider `random.nope` is not configured"),
        "{err:#}"
    );
}

#[test]
fn instance_sources_round_trip() {
    for (source, alias) in [
        ("hashicorp/aws", None),
        ("hashicorp/aws", Some("west")),
        ("registry.opentofu.org/hashicorp/aws", None),
        ("registry.opentofu.org/hashicorp/aws", Some("eu")),
    ] {
        let instance = instance_source(source, alias);
        assert_eq!(split_instance(&instance), (source, alias), "{instance}");
    }
}

#[tokio::test]
async fn any_node_failure_fails_the_plan() {
    let dir = tempfile::tempdir().unwrap();
    let pm = manager(dir.path());
    let backend = SqliteBackend::open_memory().unwrap();
    backend.initialize().await.unwrap();
    let ws_id = backend.create_workspace("default").await.unwrap();
    // Applies and destroys write under this process's locks.
    let all = [oxid::state::models::WORKSPACE_LOCK_ADDRESS.to_string()];
    let holder = oxid::state::lock::process_holder();
    backend
        .acquire_locks(&ws_id, &all, holder, 0)
        .await
        .unwrap();
    let mut ws = parse_hcl(
        r#"
resource "random_pet" "ok" { count = 12 }
resource "random_pet" "bad" { length = var.missing }
resource "random_pet" "after_bad" { prefix = random_pet.bad.id }
"#,
        Path::new("main.tf"),
    )
    .unwrap();
    ws.resolve_provider_sources();
    for parallelism in [1, 10] {
        let err = ResourceEngine::new(Arc::clone(&pm), parallelism)
            .plan(&ws, &backend, &ws_id, &PlanOptions::default())
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("random_pet.bad: invalid configuration"),
            "parallelism {parallelism}: {err:#}"
        );
    }
    pm.stop_all().await.unwrap();
}

#[tokio::test]
async fn targeted_destroy_takes_dependents_and_spares_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let pm = manager(dir.path());
    let backend: Arc<dyn StateBackend> = Arc::new(SqliteBackend::open_memory().unwrap());
    backend.initialize().await.unwrap();
    let ws_id = backend.create_workspace("default").await.unwrap();
    // Applies and destroys write under this process's locks.
    let all = [oxid::state::models::WORKSPACE_LOCK_ADDRESS.to_string()];
    let holder = oxid::state::lock::process_holder();
    backend
        .acquire_locks(&ws_id, &all, holder, 0)
        .await
        .unwrap();
    let engine = ResourceEngine::new(Arc::clone(&pm), 10);
    let to_apply = engine
        .plan(&workspace(), &*backend, &ws_id, &PlanOptions::default())
        .await
        .unwrap();
    engine
        .apply(
            &workspace(),
            Arc::clone(&backend),
            &ws_id,
            &to_apply,
            None,
            || {},
        )
        .await
        .unwrap();

    // An instance target takes its dependents (null_resource.each reads random_id.cnt, so the
    // graph makes every instance of it a dependent), not its siblings.
    let destroyed = engine
        .destroy(
            &workspace(),
            Arc::clone(&backend),
            &ws_id,
            &["random_id.cnt[1]".to_string()],
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!((destroyed.destroyed, destroyed.failed), (4, 0));

    // A chain link takes everything after it, nothing before.
    let destroyed = engine
        .destroy(
            &workspace(),
            Arc::clone(&backend),
            &ws_id,
            &["null_resource.c1".to_string()],
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!((destroyed.destroyed, destroyed.failed), (2, 0));
    let mut left: Vec<String> = backend
        .list_resources(&ws_id, &Default::default())
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.address)
        .collect();
    left.sort();
    assert_eq!(left.len(), 14, "{left:?}");
    for gone in [
        "random_id.cnt[1]",
        r#"null_resource.each["a"]"#,
        "null_resource.c1",
        "null_resource.c2",
    ] {
        assert!(!left.iter().any(|a| a == gone), "{gone} still in {left:?}");
    }
    for kept in ["null_resource.c0", "random_id.cnt[0]", "random_id.cnt[2]"] {
        assert!(
            left.iter().any(|a| a == kept),
            "{kept} missing from {left:?}"
        );
    }

    // prevent_destroy elsewhere does not block a targeted destroy, but does block its target.
    let mut guarded = workspace();
    for r in &mut guarded.resources {
        if r.name == "independent" || r.name == "c0" {
            r.lifecycle.prevent_destroy = true;
        }
    }
    let destroyed = engine
        .destroy(
            &guarded,
            Arc::clone(&backend),
            &ws_id,
            &["random_pet.aliased".to_string()],
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(destroyed.destroyed, 1);
    let err = engine
        .destroy(
            &guarded,
            Arc::clone(&backend),
            &ws_id,
            &["random_pet.root".to_string()],
            None,
            None,
        )
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("prevent_destroy"), "{err:#}");

    engine
        .destroy(&workspace(), Arc::clone(&backend), &ws_id, &[], None, None)
        .await
        .unwrap();
    assert_eq!(backend.count_resources(&ws_id).await.unwrap(), 0);
    pm.stop_all().await.unwrap();
}
