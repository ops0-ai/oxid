//! Module addresses in state: tfstate import, sync and export keep resources in modules at
//! their own addresses (`module.a.x`, `module.a[0].x`, `module.a["k"].module.b.x`), and `state
//! list`, `mv`, `rm` and `recover` take them, a module instance covering every row in it, with
//! every row locked and a move all or nothing. Postgres runs only when OXID_TEST_PG_URL is set.
//! The export test uses the real hashicorp/null provider (downloaded on first use).

#[cfg(feature = "postgres")]
mod common;
#[path = "common/tofu.rs"]
mod tofu;

use std::path::Path;
use std::process::{Command, Output, Stdio};

use oxid::state::backend::StateBackend;
use oxid::state::error::StateError;
use oxid::state::models::{Move, ResourceFilter, ResourceState};

const NULL: &str = r#"provider[\"registry.terraform.io/hashicorp/null\"]"#;

/// Terraform state with a resource of one name at the root and in several module instances,
/// a for_each instance in a module instance, a nested module and a data source in a module.
fn module_state() -> String {
    let resource = |module: &str, mode: &str, ty: &str, name: &str, instance: &str| {
        let module = match module {
            "" => String::new(),
            m => format!(r#""module": "{}","#, m.replace('"', "\\\"")),
        };
        format!(
            r#"{{{module} "mode": "{mode}", "type": "{ty}", "name": "{name}",
                "provider": "{NULL}", "instances": [{instance}]}}"#
        )
    };
    let null = |id: &str| {
        format!(r#"{{"schema_version": 0, "attributes": {{"id": "{id}", "triggers": null}}}}"#)
    };
    let keyed =
        r#"{"index_key": "k", "schema_version": 0, "attributes": {"id": "dk", "triggers": null}}"#;
    let data = r#"{"schema_version": 0, "attributes": {"has_computed_default": "default",
        "id": "static", "inputs": null, "outputs": null, "random": "1"}}"#;
    // The root's `x` has a sensitive trigger in the configuration; the modules' copies do not.
    let root = r#"{"schema_version": 0, "attributes": {"id": "root", "triggers": {"s": "hunter2"}},
        "sensitive_attributes": [[{"type": "get_attr", "value": "triggers"},
            {"type": "index", "value": {"value": "s", "type": "string"}}]]}"#;
    let resources = [
        resource("", "managed", "null_resource", "x", root),
        resource("module.a", "managed", "null_resource", "x", &null("a")),
        resource("module.a", "data", "null_data_source", "d", data),
        resource("module.b", "managed", "null_resource", "x", &null("b")),
        resource("module.c[0]", "managed", "null_resource", "x", &null("c0")),
        resource("module.d[\"k\"]", "managed", "null_resource", "y", keyed),
        resource(
            "module.d[\"k\"].module.e",
            "managed",
            "null_resource",
            "x",
            &null("de"),
        ),
    ];
    format!(
        r#"{{"version": 4, "terraform_version": "1.0.0", "serial": 1, "lineage": "l",
            "outputs": {{}}, "resources": [{}]}}"#,
        resources.join(",")
    )
}

/// A provider configured in child module `module.b`, as Terraform state writes it.
const IN_CHILD: &str = "module.b.provider[\"registry.terraform.io/hashicorp/null\"]";

/// `module_state()` with `module.b`'s resource using the provider configured in that module.
fn child_provider_state() -> String {
    let mut state: serde_json::Value = serde_json::from_str(&module_state()).unwrap();
    for r in state["resources"].as_array_mut().unwrap() {
        if r["module"] == "module.b" {
            r["provider"] = IN_CHILD.into();
        }
    }
    state.to_string()
}

/// The rows of `module_state()`: address, module path, mode, index key.
const ROWS: [(&str, &str, &str, Option<&str>); 7] = [
    ("module.a.data.null_data_source.d", "module.a", "data", None),
    ("module.a.null_resource.x", "module.a", "managed", None),
    ("module.b.null_resource.x", "module.b", "managed", None),
    (
        "module.c[0].null_resource.x",
        "module.c[0]",
        "managed",
        None,
    ),
    (
        "module.d[\"k\"].module.e.null_resource.x",
        "module.d[\"k\"].module.e",
        "managed",
        None,
    ),
    (
        "module.d[\"k\"].null_resource.y[\"k\"]",
        "module.d[\"k\"]",
        "managed",
        Some("k"),
    ),
    ("null_resource.x", "", "managed", None),
];

async fn rows_of(b: &dyn StateBackend, ws: &str) -> Vec<ResourceState> {
    let mut rows = b
        .list_resources(ws, &ResourceFilter::default())
        .await
        .unwrap();
    rows.sort_by(|a, b| a.address.cmp(&b.address));
    rows
}

#[track_caller]
fn assert_rows(rows: &[ResourceState], want: &[(&str, &str, &str, Option<&str>)]) {
    let got: Vec<_> = rows
        .iter()
        .map(|r| {
            (
                r.address.as_str(),
                r.module_path.as_str(),
                r.resource_mode.as_str(),
                r.index_key.as_deref(),
            )
        })
        .collect();
    assert_eq!(got, want);
}

// ─── Backend scenarios (run against every backend) ──────────────────────────

/// Import and sync store each module instance's copy as its own row with its module path
/// (never collapsed at a root address); sync removes a module row the file no longer has; a
/// provider configured in a child module is stored verbatim.
async fn check_module_import_and_sync(b: &dyn StateBackend) {
    let ws = b.create_workspace("mods").await.unwrap();
    b.lock_all(&ws).await;
    let state = child_provider_state();
    let imported = b.import_tfstate(&ws, &state, None, H).await.unwrap();
    assert_eq!((imported.imported, imported.skipped), (7, 0));
    let rows = rows_of(b, &ws).await;
    assert_rows(&rows, &ROWS);
    assert_eq!(rows[2].provider_source, IN_CHILD);
    let id = |r: &ResourceState| -> serde_json::Value {
        serde_json::from_str::<serde_json::Value>(&r.attributes_json).unwrap()["id"].clone()
    };
    assert_eq!(id(&rows[1]), "a");
    assert_eq!(id(&rows[6]), "root");

    // The same state again: every row found where it is.
    let synced = b.sync_tfstate(&ws, &state, None, H).await.unwrap();
    assert_eq!((synced.added, synced.removed), (0, 0));
    assert_rows(&rows_of(b, &ws).await, &ROWS);

    // Without module.c[0]: its row is removed, the others stay.
    let mut without: serde_json::Value = serde_json::from_str(&state).unwrap();
    without["resources"]
        .as_array_mut()
        .unwrap()
        .retain(|r| r["module"] != "module.c[0]");
    let synced = b
        .sync_tfstate(&ws, &without.to_string(), None, H)
        .await
        .unwrap();
    assert_eq!((synced.added, synced.removed), (0, 1));
    let rest: Vec<_> = ROWS
        .iter()
        .filter(|r| r.1 != "module.c[0]")
        .copied()
        .collect();
    assert_rows(&rows_of(b, &ws).await, &rest);

    // Synced into an empty workspace, every row is inserted with its module path.
    let fresh = b.create_workspace("synced").await.unwrap();
    b.lock_all(&fresh).await;
    let synced = b.sync_tfstate(&fresh, &state, None, H).await.unwrap();
    assert_eq!((synced.added, synced.removed), (7, 0));
    assert_rows(&rows_of(b, &fresh).await, &ROWS);
}

/// `move_resources` moves rows in one transaction: each takes its destination's module path,
/// name and index key, and its history; one stale move (here the last) leaves every row where
/// it was. `move_resource` derives the module path too.
/// A workspace an earlier oxid imported the modular state into holds `null_resource.x` with
/// module.a's object (copies collapsed at the root address). Importing again would track that
/// object twice, so it is refused, writing nothing; sync replaces the root row with the root's
/// own object and adds module.a's, so one row tracks each object.
async fn check_collapsed_import(b: &dyn StateBackend) {
    // Not refused: the same import again (the root row holds the root's own object), and a
    // root row elsewhere sharing a module object's type and id (ids can repeat: `none`).
    let again = b.create_workspace("again").await.unwrap();
    b.lock_all(&again).await;
    b.import_tfstate(&again, &module_state(), None, H)
        .await
        .unwrap();
    let imported = b
        .import_tfstate(&again, &module_state(), None, H)
        .await
        .unwrap();
    assert_eq!((imported.imported, imported.skipped), (0, 7));
    let other = b.create_workspace("other").await.unwrap();
    b.lock_all(&other).await;
    let mut q = ResourceState::new(&other, "null_resource", "q", "null_resource.q");
    q.attributes_json = r#"{"id":"a","triggers":null}"#.into();
    b.upsert_resource_checked(&q, None, H).await.unwrap();
    b.import_tfstate(&other, &module_state(), None, H)
        .await
        .unwrap();

    let ws = b.create_workspace("old").await.unwrap();

    b.lock_all(&ws).await;
    let mut old = ResourceState::new(&ws, "null_resource", "x", "null_resource.x");
    old.attributes_json = r#"{"id":"a","triggers":null}"#.into();
    b.upsert_resource_checked(&old, None, H).await.unwrap();
    let e = b
        .import_tfstate(&ws, &module_state(), None, H)
        .await
        .unwrap_err();
    let e = format!("{e:#}");
    assert!(
        e.contains("null_resource.x (the same object as module.a.null_resource.x)"),
        "{e}"
    );
    assert!(e.contains("oxid workspace new"), "{e}");
    assert_eq!(rows_of(b, &ws).await.len(), 1, "nothing imported");

    b.sync_tfstate(&ws, &module_state(), None, H).await.unwrap();
    let rows = rows_of(b, &ws).await;
    assert_rows(&rows, &ROWS);
    let ids: Vec<String> = rows
        .iter()
        .filter(|r| r.resource_mode == "managed")
        .map(|r| {
            serde_json::from_str::<serde_json::Value>(&r.attributes_json).unwrap()["id"].to_string()
        })
        .collect();
    let mut unique = ids.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), ids.len(), "one row per object: {ids:?}");
}

async fn check_move_resources(b: &dyn StateBackend) {
    let ws = b.create_workspace("moves").await.unwrap();
    b.lock_all(&ws).await;
    let mut version = std::collections::HashMap::new();
    for address in ["module.a.null_resource.x", "module.a.null_resource.y[0]"] {
        let (ty, name) = (
            "null_resource",
            if address.contains(".x") { "x" } else { "y" },
        );
        let mut r = ResourceState::new(&ws, ty, name, address);
        r.index_key = address.ends_with("[0]").then(|| "0".to_string());
        assert_eq!(r.module_path, "module.a", "ResourceState::new");
        version.insert(
            address,
            b.upsert_resource_checked(&r, None, H).await.unwrap(),
        );
        b.record_resource_history(&ws, address, "create", None, None, H)
            .await
            .unwrap();
    }
    let mv = |from: &str, to: &str, v: i64| Move {
        from: from.into(),
        to: to.into(),
        expected_version: v,
        revision: None,
    };
    let x = version["module.a.null_resource.x"];
    let y = version["module.a.null_resource.y[0]"];
    let serial = b.get_workspace("moves").await.unwrap().unwrap().serial;

    let stale = [
        mv("module.a.null_resource.x", "module.b.null_resource.x", x),
        mv(
            "module.a.null_resource.y[0]",
            "module.b.null_resource.y[0]",
            y + 1,
        ),
    ];
    let e = b.move_resources(&ws, &stale, H).await.unwrap_err();
    assert!(
        matches!(
            e.downcast_ref::<StateError>(),
            Some(StateError::StaleResource { .. })
        ),
        "{e:#}"
    );
    let before = [
        ("module.a.null_resource.x", "module.a", "managed", None),
        (
            "module.a.null_resource.y[0]",
            "module.a",
            "managed",
            Some("0"),
        ),
    ];
    assert_rows(&rows_of(b, &ws).await, &before);
    // A destination an earlier move of the batch took: nothing moves either.
    let taken = [
        mv("module.a.null_resource.x", "module.b.null_resource.x", x),
        mv("module.a.null_resource.y[0]", "module.b.null_resource.x", y),
    ];
    let e = b.move_resources(&ws, &taken, H).await.unwrap_err();
    assert!(
        matches!(
            e.downcast_ref::<StateError>(),
            Some(StateError::StaleResource { .. })
        ),
        "{e:#}"
    );
    assert_rows(&rows_of(b, &ws).await, &before);
    let unchanged = b.get_workspace("moves").await.unwrap().unwrap().serial;
    assert_eq!(unchanged, serial, "nothing written");

    let moves = [
        mv(
            "module.a.null_resource.x",
            "module.b[\"k\"].null_resource.z",
            x,
        ),
        mv("module.a.null_resource.y[0]", "null_resource.y[\"j\"]", y),
    ];
    let versions = b.move_resources(&ws, &moves, H).await.unwrap();
    assert!(versions[0] > x && versions[1] > y, "{versions:?}");
    let rows = rows_of(b, &ws).await;
    assert_rows(
        &rows,
        &[
            (
                "module.b[\"k\"].null_resource.z",
                "module.b[\"k\"]",
                "managed",
                None,
            ),
            ("null_resource.y[\"j\"]", "", "managed", Some("j")),
        ],
    );
    assert_eq!(rows[0].resource_name, "z");
    let history = b
        .get_resource_history(&ws, "module.b[\"k\"].null_resource.z", 10)
        .await
        .unwrap();
    // The row's history, then the move's own row (design 0008, 22.5 rule 8).
    let actions: Vec<&str> = history.iter().map(|h| h.action.as_str()).collect();
    assert_eq!(
        actions.len(),
        2,
        "the history moves with the row: {actions:?}"
    );
    assert_eq!(actions[0], "move");

    // One move, as `apply` makes them: the module path follows the destination.
    let v = b
        .move_resource(
            &ws,
            "null_resource.y[\"j\"]",
            "module.m.null_resource.y",
            "y",
            None,
            versions[1],
            H,
        )
        .await
        .unwrap();
    let row = b
        .get_resource(&ws, "module.m.null_resource.y")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (row.module_path.as_str(), row.index_key, row.version),
        ("module.m", None, v)
    );
}

async fn sqlite() -> oxid::state::sqlite::SqliteBackend {
    let b = oxid::state::sqlite::SqliteBackend::open_memory().unwrap();
    b.initialize().await.unwrap();
    b
}

#[tokio::test]
async fn sqlite_module_import_and_sync() {
    check_module_import_and_sync(&sqlite().await).await;
}

#[tokio::test]
async fn sqlite_move_resources() {
    check_move_resources(&sqlite().await).await;
}

#[tokio::test]
async fn sqlite_collapsed_import() {
    check_collapsed_import(&sqlite().await).await;
}

#[cfg(feature = "postgres")]
mod pg {
    use oxid::state::postgres::PostgresBackend;

    /// A backend in a schema of its own, and the schema to drop.
    async fn backend() -> Option<(PostgresBackend, String, String)> {
        let url = crate::common::pg_url()?;
        let schema = format!("oxid_t_{}", uuid::Uuid::new_v4().simple());
        let b = PostgresBackend::connect(&url, &schema).await.unwrap();
        oxid::state::backend::StateBackend::initialize(&b)
            .await
            .unwrap();
        Some((b, url, schema))
    }

    async fn drop_schema(url: &str, schema: &str) {
        let pool = sqlx::PgPool::connect(url).await.unwrap();
        sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
            .execute(&pool)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn pg_module_import_and_sync() {
        let Some((b, url, schema)) = backend().await else {
            return;
        };
        super::check_module_import_and_sync(&b).await;
        drop_schema(&url, &schema).await;
    }

    #[tokio::test]
    async fn pg_move_resources() {
        let Some((b, url, schema)) = backend().await else {
            return;
        };
        super::check_move_resources(&b).await;
        drop_schema(&url, &schema).await;
    }

    #[tokio::test]
    async fn pg_collapsed_import() {
        let Some((b, url, schema)) = backend().await else {
            return;
        };
        super::check_collapsed_import(&b).await;
        drop_schema(&url, &schema).await;
    }
}

// ─── CLI ────────────────────────────────────────────────────────────────────

fn oxid_env(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .env_remove("OXID_DATABASE_SCHEMA")
        .env_remove("OXID_STATE_ENCRYPTION_KEY")
        .env_remove("OXID_WORKSPACE")
        .env_remove("TF_WORKSPACE")
        .env_remove("OXID_TEST_FAULT")
        .stdin(Stdio::null());
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd.output().unwrap()
}

fn oxid(dir: &Path, args: &[&str]) -> Output {
    oxid_env(dir, args, &[])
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

/// The rows of workspace `default` of the project's SQLite state.
fn cli_rows(dir: &Path) -> Vec<ResourceState> {
    let path = dir.join(".oxid/oxid.db");
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let b = oxid::state::sqlite::SqliteBackend::open(path.to_str().unwrap()).unwrap();
        let ws = b.get_workspace("default").await.unwrap().unwrap();
        rows_of(&b, &ws.id).await
    })
}

fn addresses(rows: &[ResourceState]) -> Vec<&str> {
    rows.iter().map(|r| r.address.as_str()).collect()
}

/// `ROWS` in `tofu state list`'s order (1.11.5, the same state): the root first, shorter
/// module paths before longer, data sources before managed resources.
const TOFU_LIST_ORDER: [&str; 7] = [
    "null_resource.x",
    "module.a.data.null_data_source.d",
    "module.a.null_resource.x",
    "module.b.null_resource.x",
    "module.c[0].null_resource.x",
    "module.d[\"k\"].null_resource.y[\"k\"]",
    "module.d[\"k\"].module.e.null_resource.x",
];

/// The addresses `oxid state list` prints.
fn listed(out: &str) -> Vec<String> {
    // One address per line (stdout); oxid's notes (stderr) are indented.
    let rows = out
        .lines()
        .filter(|l| !l.starts_with(' ') && l.contains('.'));
    rows.map(str::to_string).collect()
}

/// A project directory with no configuration where `oxid init` imported `module_state()` from
/// its terraform.tfstate.
fn imported() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("terraform.tfstate"), module_state()).unwrap();
    ok(oxid(dir.path(), &["init"]));
    assert_eq!(cli_rows(dir.path()).len(), 7);
    dir
}

/// Adds a pending `create` at `address` as a crashed run leaves one, returning its id; with
/// `add` false, removes the operation whose id is `address`.
fn journal(dir: &Path, address: &str, add: bool) -> String {
    let path = dir.join(".oxid/oxid.db");
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let b = oxid::state::sqlite::SqliteBackend::open(path.to_str().unwrap()).unwrap();
        if !add {
            // Removed under a lock on its address, as every journal write is.
            let ws = b.get_workspace("default").await.unwrap().unwrap().id;
            let ops = b.list_pending_ops(&ws, H).await.unwrap();
            let op = ops.iter().find(|o| o.id == address).unwrap();
            let lock = b.acquire_locks(&ws, std::slice::from_ref(&op.address), H, 60);
            let lock = lock.await.unwrap();
            b.remove_pending_op(address, H).await.unwrap();
            let ids: Vec<String> = lock.into_iter().map(|l| l.lock_id).collect();
            b.release_locks(&ids).await.unwrap();
            return address.to_string();
        }
        let ws = b.get_workspace("default").await.unwrap().unwrap().id;
        let id = uuid::Uuid::new_v4().to_string();
        b.journal(&oxid::state::models::PendingOp {
            id: id.clone(),
            workspace_id: ws,
            run_id: None,
            address: address.to_string(),
            action: "create".to_string(),
            planned_json: None,
            created_at: chrono::Utc::now().to_rfc3339(),
        })
        .await
        .unwrap();
        id
    })
}

/// Holds locks on `addresses` as another host's run would (released when dropped).
struct Held(Vec<String>, std::path::PathBuf);

impl Held {
    fn new(dir: &Path, addresses: &[&str]) -> Self {
        let path = dir.join(".oxid/oxid.db");
        let ids = tokio::runtime::Runtime::new().unwrap().block_on(async {
            let b = oxid::state::sqlite::SqliteBackend::open(path.to_str().unwrap()).unwrap();
            let ws = b.get_workspace("default").await.unwrap().unwrap().id;
            let addresses: Vec<String> = addresses.iter().map(|a| a.to_string()).collect();
            let locks = b
                .acquire_locks(&ws, &addresses, "carol@elsewhere pid=1", 600)
                .await
                .unwrap();
            locks.into_iter().map(|l| l.lock_id).collect()
        });
        Held(ids, path)
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        let path = self.1.to_str().unwrap().to_string();
        let ids = std::mem::take(&mut self.0);
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let b = oxid::state::sqlite::SqliteBackend::open(&path).unwrap();
            b.release_locks(&ids).await.unwrap();
        });
    }
}

/// `state list --filter module=` matches one module path exactly (not the modules inside).
#[test]
fn state_list_filters_by_module_path() {
    let dir = imported();
    let all = ok(oxid(dir.path(), &["state", "list"]));
    assert_eq!(listed(&all), TOFU_LIST_ORDER);
    let a = ok(oxid(
        dir.path(),
        &["state", "list", "--filter", "module=module.a"],
    ));
    assert_eq!(
        listed(&a),
        [
            "module.a.data.null_data_source.d",
            "module.a.null_resource.x"
        ]
    );
    let d = ok(oxid(
        dir.path(),
        &["state", "list", "--filter", "module=module.d[\"k\"]"],
    ));
    assert_eq!(listed(&d), ["module.d[\"k\"].null_resource.y[\"k\"]"]);
}

/// `state mv` from the root into a module and back, from one instance to another, and of a
/// whole module instance (with the modules in it); the module path, name and key follow the
/// destination. A failure in the middle, or a lock held on any source or destination row,
/// leaves every row where it was.
#[test]
fn state_mv_takes_module_addresses() {
    let dir = imported();
    let d = dir.path();
    let row = |address: &str| {
        let rows = cli_rows(d);
        rows.into_iter().find(|r| r.address == address)
    };

    ok(oxid(
        d,
        &["state", "mv", "null_resource.x", "module.m.null_resource.x"],
    ));
    let moved = row("module.m.null_resource.x").expect("moved into module.m");
    assert_eq!(moved.module_path, "module.m");
    assert!(row("null_resource.x").is_none());
    ok(oxid(
        d,
        &["state", "mv", "module.m.null_resource.x", "null_resource.w"],
    ));
    let back = row("null_resource.w").expect("moved back to the root");
    assert_eq!(
        (back.module_path.as_str(), back.resource_name.as_str()),
        ("", "w")
    );
    ok(oxid(
        d,
        &[
            "state",
            "mv",
            "module.c[0].null_resource.x",
            "module.c[1].null_resource.x",
        ],
    ));
    assert_eq!(
        row("module.c[1].null_resource.x").unwrap().module_path,
        "module.c[1]"
    );

    // A whole module instance: every row in it, nested modules too.
    let out = ok(oxid(d, &["state", "mv", "module.d[\"k\"]", "module.f"]));
    assert!(out.contains("module.f.module.e.null_resource.x"), "{out}");
    let f = row("module.f.null_resource.y[\"k\"]").unwrap();
    assert_eq!(
        (f.module_path.as_str(), f.index_key.as_deref()),
        ("module.f", Some("k"))
    );
    let fe = row("module.f.module.e.null_resource.x").unwrap();
    assert_eq!(fe.module_path, "module.f.module.e");
    let after_f = addresses(&cli_rows(d))
        .iter()
        .map(|a| a.to_string())
        .collect::<Vec<_>>();
    assert!(
        !after_f.iter().any(|a| a.starts_with("module.d")),
        "{after_f:?}"
    );

    // The second row's move fails: neither row moves.
    let fault = [(
        "OXID_TEST_FAULT",
        "fail-move-row:module.f.null_resource.y[\"k\"]",
    )];
    let out = fails(oxid_env(
        d,
        &["state", "mv", "module.f", "module.g"],
        &fault,
    ));
    assert!(out.contains("injected state move failure"), "{out}");
    let now: Vec<String> = addresses(&cli_rows(d))
        .iter()
        .map(|a| a.to_string())
        .collect();
    assert_eq!(now, after_f);

    // A destination row locked by another run: nothing moves (and nothing else is locked).
    {
        let _held = Held::new(d, &["module.g.module.e.null_resource.x"]);
        let out = fails(oxid(d, &["state", "mv", "module.f", "module.g"]));
        assert!(out.contains("carol@elsewhere"), "{out}");
        let now: Vec<String> = addresses(&cli_rows(d))
            .iter()
            .map(|a| a.to_string())
            .collect();
        assert_eq!(now, after_f);
    }
    ok(oxid(d, &["state", "mv", "module.f", "module.g"]));
    assert!(row("module.g.module.e.null_resource.x").is_some());

    // Refused: into itself, onto a taken address, a module to a resource, another type.
    let out = fails(oxid(d, &["state", "mv", "module.g", "module.g.module.h"]));
    assert!(out.contains("inside module.g"), "{out}");
    // A module instance with rows, even where no address collides (module.b has no `d`).
    let out = fails(oxid(d, &["state", "mv", "module.a", "module.b"]));
    assert!(out.contains("module.b already exists in state"), "{out}");
    let out = fails(oxid(
        d,
        &[
            "state",
            "mv",
            "module.a.null_resource.x",
            "module.b.null_resource.x",
        ],
    ));
    assert!(
        out.contains("'module.b.null_resource.x' already exists"),
        "{out}"
    );
    let out = fails(oxid(d, &["state", "mv", "module.a", "null_resource.q"]));
    assert!(out.contains("moves to a module instance"), "{out}");
    let out = fails(oxid(
        d,
        &[
            "state",
            "mv",
            "module.a.null_resource.x",
            "module.a.data.null_resource.x",
        ],
    ));
    assert!(out.contains("resource types differ"), "{out}");
    let out = fails(oxid(d, &["state", "mv", "module.zz", "module.yy"]));
    assert!(out.contains("not found"), "{out}");
}

/// `state rm` of a module instance removes every row in it (nested modules too), each
/// locked: a lock held on one of them removes nothing.
#[test]
fn state_rm_takes_module_addresses() {
    let dir = imported();
    let d = dir.path();
    {
        let _held = Held::new(d, &["module.d[\"k\"].module.e.null_resource.x"]);
        let out = fails(oxid(d, &["state", "rm", "module.d[\"k\"]"]));
        assert!(out.contains("carol@elsewhere"), "{out}");
        assert_eq!(cli_rows(d).len(), 7);
    }
    // An operation started but never saved under it (a create with no row yet): rm and mv
    // refuse, naming it.
    let pending = "module.d[\"k\"].module.e.null_resource.new";
    let op = journal(d, pending, true);
    for args in [
        &["state", "rm", "module.d[\"k\"]"][..],
        &["state", "mv", "module.d[\"k\"]", "module.z"],
    ] {
        let out = fails(oxid(d, args));
        assert!(
            out.contains(&format!("never saved at {pending} (create)")),
            "{out}"
        );
        assert_eq!(cli_rows(d).len(), 7);
    }
    journal(d, &op, false);
    let out = ok(oxid(d, &["state", "rm", "module.d[\"k\"]"]));
    assert!(
        out.contains("module.d[\"k\"].module.e.null_resource.x"),
        "{out}"
    );
    // Each removal is recorded in history.
    let history = tokio::runtime::Runtime::new().unwrap().block_on(async {
        let path = d.join(".oxid/oxid.db");
        let b = oxid::state::sqlite::SqliteBackend::open(path.to_str().unwrap()).unwrap();
        let ws = b.get_workspace("default").await.unwrap().unwrap().id;
        let removed = "module.d[\"k\"].null_resource.y[\"k\"]";
        b.get_resource_history(&ws, removed, 10).await.unwrap()
    });
    assert_eq!(history[0].action, "delete", "{history:?}");
    // `module.c` is the instance without a key, not `module.c[0]`: refused, naming it.
    let out = fails(oxid(d, &["state", "rm", "module.c"]));
    assert!(out.contains("name each instance: module.c[0]"), "{out}");
    assert_eq!(cli_rows(d).len(), 5);
    ok(oxid(d, &["state", "rm", "module.c[0].null_resource.x"]));
    let want: Vec<&str> = ROWS
        .iter()
        .map(|r| r.0)
        .filter(|a| !a.starts_with("module.d") && !a.starts_with("module.c"))
        .collect();
    assert_eq!(addresses(&cli_rows(d)), want);
    let out = fails(oxid(d, &["state", "rm", "module.c"]));
    assert!(out.contains("not found"), "{out}");
}

/// `state recover` saves a module object with its module path.
#[test]
fn state_recover_keeps_the_module_path() {
    let dir = imported();
    let d = dir.path();
    let ws = tokio::runtime::Runtime::new().unwrap().block_on(async {
        let path = d.join(".oxid/oxid.db");
        let b = oxid::state::sqlite::SqliteBackend::open(path.to_str().unwrap()).unwrap();
        b.get_workspace("default").await.unwrap().unwrap().id
    });
    let errored = serde_json::json!({
        "format_version": 1,
        "oxid_version": "test",
        "run_id": null,
        "workspace": "default",
        "workspace_id": ws,
        "error": "injected",
        "objects": [{
            "address": "module.r[2].null_resource.n",
            "write": "upsert",
            "action": "create",
            "resource_type": "null_resource",
            "resource_name": "n",
            "provider_source": "hashicorp/null",
            "status": "created",
            "attributes": {"id": "9", "triggers": null},
            "schema_version": 0,
            "error": "injected"
        }]
    });
    std::fs::write(d.join("errored.json"), errored.to_string()).unwrap();
    ok(oxid(d, &["state", "recover", "errored.json"]));
    let rows = cli_rows(d);
    let r = rows
        .iter()
        .find(|r| r.address == "module.r[2].null_resource.n")
        .unwrap();
    assert_eq!(r.module_path, "module.r[2]");
}

/// The configuration `module_state()` was written for.
const MODULE_CONFIG: [(&str, &str); 3] = [
    (
        "main.tf",
        r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "3.2.4" }
  }
}
variable "secret" {
  default   = "hunter2"
  sensitive = true
}
resource "null_resource" "x" {
  triggers = { s = var.secret }
}
module "a" { source = "./m" }
module "b" { source = "./m" }
module "c" {
  source = "./m"
  count  = 1
}
module "d" {
  source   = "./n"
  for_each = toset(["k"])
}
"#,
    ),
    (
        "m/main.tf",
        r#"
resource "null_resource" "x" {}
data "null_data_source" "d" {}
"#,
    ),
    (
        "n/main.tf",
        r#"
module "e" { source = "../m" }
resource "null_resource" "y" { for_each = toset(["k"]) }
"#,
    ),
];

/// Export writes each row back under its module (`module`, mode, type, name, key), import
/// takes it back as the same rows, and Terraform and OpenTofu plan no changes with it for the
/// configuration it came from. A root-only configuration planned against it plans the module
/// rows' deletion, as OpenTofu does for removed module calls. A provider configured in a child
/// module is exported verbatim.
#[test]
fn module_state_export_round_trips() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    // Root-only: the loader still refuses module blocks; this installs the null provider.
    std::fs::write(
        d.join("main.tf"),
        MODULE_CONFIG[0].1.split("module \"a\"").next().unwrap(),
    )
    .unwrap();
    ok(oxid(d, &["init"]));
    std::fs::write(d.join("in.tfstate"), module_state()).unwrap();
    ok(oxid(d, &["import", "tfstate", "in.tfstate"]));

    // Imported from a file this configuration does not name: no live state to check, -force.
    let out = oxid(d, &["state", "export", "-force"]);
    let exported = out.stdout.clone();
    ok(out);
    let summary = |state: &serde_json::Value| {
        let mut rs: Vec<String> = state["resources"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                let keys: Vec<_> = r["instances"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|i| (i["index_key"].clone(), i["attributes"]["id"].clone()))
                    .collect();
                format!(
                    "{} {} {}.{} {} {keys:?}",
                    r["module"], r["mode"], r["type"], r["name"], r["provider"]
                )
            })
            .collect();
        rs.sort();
        rs
    };
    let state: serde_json::Value = serde_json::from_slice(&exported).unwrap();
    let source: serde_json::Value = serde_json::from_str(&module_state()).unwrap();
    assert_eq!(summary(&state), summary(&source));
    assert_eq!(state["resources"].as_array().unwrap().len(), 7);
    // Marks by full address: the configuration's root `x` marks only the root's.
    for r in state["resources"].as_array().unwrap() {
        let marks = &r["instances"][0]["sensitive_attributes"];
        let root_x = r["module"].is_null() && r["name"] == "x";
        assert_eq!(marks.as_array().unwrap().is_empty(), !root_x, "{r:#}");
    }

    // Imported again (a copy with a new lineage, its objects shared on purpose: one state
    // belongs in one workspace): the same rows.
    ok(oxid(d, &["workspace", "new", "again"]));
    let mut copy = state.clone();
    copy["lineage"] = serde_json::json!("copy-of-l");
    std::fs::write(d.join("exported.tfstate"), copy.to_string()).unwrap();
    let again = [("OXID_WORKSPACE", "again")];
    ok(oxid_env(
        d,
        &[
            "import",
            "tfstate",
            "-allow-shared-objects",
            "exported.tfstate",
        ],
        &again,
    ));
    let out = ok(oxid_env(d, &["state", "list"], &again));
    assert_eq!(listed(&out), TOFU_LIST_ORDER);

    // The root-only configuration deletes the managed module rows, as OpenTofu plans them
    // for a removed module call (design 0002, T6).
    let managed_in_modules: Vec<&str> = ROWS
        .iter()
        .filter(|r| !r.1.is_empty() && r.2 == "managed")
        .map(|r| r.0)
        .collect();
    let out = ok(oxid(d, &["plan", "-refresh=false"]));
    for a in &managed_in_modules {
        assert!(
            out.contains(&format!("# {a} will be destroyed")),
            "{a}: {out}"
        );
    }
    assert_eq!(cli_rows(d).len(), 7, "nothing deleted");
    // What deletes nothing in a module plans nothing in one.
    let plan = ok(oxid(d, &["plan", "-target=null_resource.x"]));
    assert!(!plan.contains("will be destroyed"), "{plan}");

    // Terraform and OpenTofu take the export over with no changes.
    let files: Vec<(&str, &[u8])> = MODULE_CONFIG
        .iter()
        .map(|(p, c)| (*p, c.as_bytes()))
        .collect();
    let checked: Vec<String> = ["terraform", "tofu"]
        .iter()
        .filter_map(|tool| tofu::plans_no_changes(tool, d, &files, &exported))
        .collect();
    tofu::require_checked(&checked);

    // A provider configured in a child module: written back as it was read.
    ok(oxid(d, &["workspace", "new", "child"]));
    // Its own lineage: one state belongs in one workspace.
    let mut child: serde_json::Value = serde_json::from_str(&child_provider_state()).unwrap();
    child["lineage"] = "l-child".into();
    std::fs::write(d.join("child.tfstate"), child.to_string()).unwrap();
    let env = [("OXID_WORKSPACE", "child")];
    // Its objects are default's too, on purpose.
    let args = [
        "import",
        "tfstate",
        "-allow-shared-objects",
        "child.tfstate",
    ];
    ok(oxid_env(d, &args, &env));
    // Imported from a file: no live state to check, -force.
    let out = oxid_env(d, &["state", "export", "-force"], &env);
    let state: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    // Its schema is the same provider's: no warning that it cannot be loaded.
    let out = ok(out);
    assert!(!out.contains("cannot load the schema"), "{out}");
    let b = state["resources"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["module"] == "module.b")
        .unwrap();
    assert_eq!(b["provider"], IN_CHILD);
    // Its provider configuration is gone with its module: plan stops before deleting it, as
    // OpenTofu does ("Provider configuration not present"). `plan -destroy` too.
    for args in [&["plan"][..], &["plan", "-destroy"]] {
        let out = fails(oxid_env(d, args, &env));
        assert!(out.contains("Provider configuration not present"), "{out}");
        assert!(out.contains(IN_CHILD), "{out}");
        assert!(!out.contains("will be destroyed"), "{out}");
    }
}

/// The lock holder these tests write as: every state write is fenced by its holder's locks.
#[allow(dead_code)]
const H: &str = "test-writer";

/// Writes that set a test up: each under a lock `H` takes on the address for it (none when it
/// cannot, e.g. `H` holds the workspace's), at the row's current version.
#[allow(dead_code)]
#[async_trait::async_trait]
trait TestWrites {
    async fn upsert(&self, r: &oxid::state::models::ResourceState) -> anyhow::Result<()>;
    async fn delete(&self, ws: &str, address: &str) -> anyhow::Result<()>;
    async fn journal(&self, op: &oxid::state::models::PendingOp) -> anyhow::Result<()>;
    /// `H` takes the workspace's lock, with no expiry.
    async fn lock_all(&self, ws: &str);
}

#[async_trait::async_trait]
impl<T: oxid::state::backend::StateBackend + ?Sized> TestWrites for T {
    async fn upsert(&self, r: &oxid::state::models::ResourceState) -> anyhow::Result<()> {
        let address = std::slice::from_ref(&r.address);
        let lock = self
            .acquire_locks(&r.workspace_id, address, H, 60)
            .await
            .ok();
        let version = self.get_resource_versions(&r.workspace_id, address).await?;
        let done = (self.upsert_resource_checked(r, version.get(&r.address).copied(), H)).await;
        if let Some(lock) = lock {
            let ids: Vec<String> = lock.into_iter().map(|l| l.lock_id).collect();
            self.release_locks(&ids).await?;
        }
        done.map(drop)
    }

    async fn delete(&self, ws: &str, address: &str) -> anyhow::Result<()> {
        let addresses = [address.to_string()];
        let lock = self.acquire_locks(ws, &addresses, H, 60).await.ok();
        let version = self.get_resource_versions(ws, &addresses).await?;
        let done = match version.get(address) {
            Some(&v) => self.delete_resource_checked(ws, address, v, H).await,
            None => Ok(()),
        };
        if let Some(lock) = lock {
            let ids: Vec<String> = lock.into_iter().map(|l| l.lock_id).collect();
            self.release_locks(&ids).await?;
        }
        done
    }

    async fn journal(&self, op: &oxid::state::models::PendingOp) -> anyhow::Result<()> {
        let address = std::slice::from_ref(&op.address);
        let lock = self
            .acquire_locks(&op.workspace_id, address, H, 60)
            .await
            .ok();
        let done = self.add_pending_op(op, H).await;
        if let Some(lock) = lock {
            let ids: Vec<String> = lock.into_iter().map(|l| l.lock_id).collect();
            self.release_locks(&ids).await?;
        }
        done
    }

    async fn lock_all(&self, ws: &str) {
        let all = [oxid::state::models::WORKSPACE_LOCK_ADDRESS.to_string()];
        self.acquire_locks(ws, &all, H, 0).await.unwrap();
    }
}
