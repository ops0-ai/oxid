//! `oxid state export`: the Terraform state it writes is imported back into equal rows, and
//! Terraform and OpenTofu (whichever is on PATH) plan no changes with it. Uses the real
//! hashicorp/null, random, time and local providers (downloaded on first use, so these tests
//! need network access). Postgres runs only when OXID_TEST_PG_URL is set.

#[cfg(feature = "postgres")]
mod common;

use std::path::Path;
use std::process::{Command, Output, Stdio};

use oxid::state::backend::StateBackend;
use oxid::state::models::{PendingOp, ResourceFilter, ResourceState};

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

const CONFIG: &str = r#"
terraform {
  required_providers {
    null   = { source = "hashicorp/null", version = "3.2.4" }
    random = { source = "hashicorp/random", version = "3.7.2" }
    time   = { source = "hashicorp/time", version = "0.13.1" }
    local  = { source = "hashicorp/local", version = "2.5.3" }
  }
}
variable "secret" {
  default   = "hunter2"
  sensitive = true
}
resource "random_id" "c" {
  count       = 2
  byte_length = 4
}
resource "null_resource" "e" {
  for_each = toset(["a", "b"])
  triggers = { k = each.key, s = var.secret }
}
resource "random_password" "p" {
  length = 12
}
resource "time_static" "t" {}
resource "local_file" "f" {
  filename = "${path.module}/out.txt"
  content  = random_id.c[0].hex
}
provider "random" { alias = "two" }
resource "random_pet" "aliased" { provider = random.two }
# A sensitive variable in an attribute the provider schema marks sensitive too.
resource "local_sensitive_file" "s" {
  filename = "${path.module}/s.txt"
  content  = var.secret
}
# Another resource's schema-sensitive attribute.
resource "null_resource" "uses_pw" {
  triggers = { pw = random_password.p.result }
}
output "hex" { value = random_id.c[0].hex }
output "pw" {
  value     = random_password.p.result
  sensitive = true
}
output "ids" { value = [for r in random_id.c : r.id] }
output "m" { value = { a = 1, b = "x" } }
# Holds the secret but is not sensitive: Terraform saves it so.
output "open" { value = nonsensitive(var.secret) }
"#;

/// Where the state lives: the project's SQLite file, or a PostgreSQL schema.
enum Db {
    Sqlite(String),
    #[cfg(feature = "postgres")]
    Pg(String, String),
}

/// The rows and lineage of a workspace, read with the library (unredacted).
fn rows(db: &Db, workspace: &str) -> (Vec<ResourceState>, String) {
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let b: Box<dyn StateBackend> = match db {
            Db::Sqlite(path) => Box::new(oxid::state::sqlite::SqliteBackend::open(path).unwrap()),
            #[cfg(feature = "postgres")]
            Db::Pg(url, schema) => Box::new(
                oxid::state::postgres::PostgresBackend::connect(url, schema)
                    .await
                    .unwrap(),
            ),
        };
        let ws = b.get_workspace(workspace).await.unwrap().unwrap();
        let mut resources = b
            .list_resources(&ws.id, &ResourceFilter::default())
            .await
            .unwrap();
        resources.sort_by(|a, b| a.address.cmp(&b.address));
        (resources, ws.lineage)
    })
}

/// `oxid output -json`: every output with its value (sensitive ones too), type and mark.
fn outputs(dir: &Path, env: &[(&str, &str)]) -> serde_json::Value {
    let o = oxid_env(dir, &["output", "-json"], env);
    let value = json(&o.stdout);
    ok(o);
    value
}

/// Terraform's `OS_ARCH` platform name of this machine.
fn platform() -> String {
    let os = match std::env::consts::OS {
        "macos" => "darwin",
        other => other,
    };
    let arch = match std::env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "amd64",
        other => other,
    };
    format!("{os}_{arch}")
}

/// A provider directory for `-plugin-dir` holding the binaries oxid installed, under both
/// registry hosts (Terraform reads `hashicorp/x` from registry.terraform.io, OpenTofu from
/// registry.opentofu.org), so neither downloads anything.
fn plugin_dir(project: &Path, into: &Path) {
    let cached = project.join(".oxid/providers/registry.terraform.io/hashicorp");
    for provider in std::fs::read_dir(cached).unwrap().flatten() {
        for version in std::fs::read_dir(provider.path()).unwrap().flatten() {
            for file in std::fs::read_dir(version.path()).unwrap().flatten() {
                let name = file.file_name().to_string_lossy().to_string();
                if !name.starts_with("terraform-provider-") {
                    continue;
                }
                for host in ["registry.terraform.io", "registry.opentofu.org"] {
                    let dir = into
                        .join(host)
                        .join("hashicorp")
                        .join(provider.file_name())
                        .join(version.file_name())
                        .join(platform());
                    std::fs::create_dir_all(&dir).unwrap();
                    std::fs::copy(file.path(), dir.join(&name)).unwrap();
                }
            }
        }
    }
}

/// `tool` (terraform or tofu) plans no changes with the exported state, run in a copy of the
/// project holding only the configuration, the file `local_file` wrote and the state.
/// Returns the tool's version, or `None` when it is not on PATH.
fn plans_no_changes(tool: &str, project: &Path, tfstate: &[u8]) -> Option<String> {
    let version = Command::new(tool).arg("version").output().ok()?;
    let version = String::from_utf8_lossy(&version.stdout)
        .lines()
        .next()
        .unwrap_or_default()
        .to_string();
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(d.join("main.tf"), CONFIG).unwrap();
    for f in ["out.txt", "s.txt"] {
        std::fs::copy(project.join(f), d.join(f)).unwrap();
    }
    std::fs::write(d.join("terraform.tfstate"), tfstate).unwrap();
    plugin_dir(project, &d.join("plugins"));
    let run = |args: &[&str]| {
        Command::new(tool)
            .current_dir(d)
            .args(args)
            .env("TF_IN_AUTOMATION", "1")
            .env("CHECKPOINT_DISABLE", "1")
            .env("NO_COLOR", "1")
            .env_remove("TF_WORKSPACE")
            .stdin(Stdio::null())
            .output()
            .unwrap()
    };
    ok(run(&[
        "init",
        "-input=false",
        "-no-color",
        "-plugin-dir=plugins",
    ]));
    let plan = run(&[
        "plan",
        "-detailed-exitcode",
        "-input=false",
        "-lock=false",
        "-no-color",
    ]);
    assert_eq!(
        plan.status.code(),
        Some(0),
        "{version} plans changes with the exported state:\n{}",
        text(&plan)
    );
    eprintln!("{version}: no changes");
    Some(version)
}

fn json(bytes: &[u8]) -> serde_json::Value {
    serde_json::from_slice(bytes).unwrap()
}

/// The export without what differs between workspaces of one state (lineage and serial).
fn content(mut state: serde_json::Value) -> serde_json::Value {
    let obj = state.as_object_mut().unwrap();
    obj.remove("lineage");
    obj.remove("serial");
    state
}

/// Apply, export, import into a new workspace and compare; returns the project directory.
fn export_round_trips(env: &[(&str, &str)], db: impl Fn(&Path) -> Db) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let db = db(d);
    std::fs::write(d.join("main.tf"), CONFIG).unwrap();
    ok(oxid_env(d, &["init"], env));
    ok(oxid_env(d, &["apply", "--auto-approve"], env));

    let stdout = oxid_env(d, &["state", "export"], env);
    let exported = stdout.stdout.clone();
    ok(stdout);
    ok(oxid_env(
        d,
        &["state", "export", "-out=exported.tfstate"],
        env,
    ));
    let file = d.join("exported.tfstate");
    assert_eq!(
        std::fs::read(&file).unwrap(),
        exported,
        "-out writes the same"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&file).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "the file holds secrets");
    }
    std::fs::write(&file, "kept").unwrap();
    let out = fails(oxid_env(
        d,
        &["state", "export", "-out=exported.tfstate"],
        env,
    ));
    assert!(out.contains("already exists"), "{out}");
    assert_eq!(std::fs::read(&file).unwrap(), b"kept", "never overwritten");
    std::fs::write(&file, &exported).unwrap();

    // The v4 format, as Terraform writes it.
    let (rows_a, lineage) = rows(&db, "default");
    let outputs_a = outputs(d, env);
    let state = json(&exported);
    assert_eq!(state["version"], 4);
    assert_eq!(state["lineage"], lineage.as_str());
    assert!(state["serial"].as_i64().unwrap() > 0);
    let resource = |ty: &str| {
        state["resources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["type"] == ty)
            .unwrap_or_else(|| panic!("no {ty}: {state:#}"))
            .clone()
    };
    let ids = resource("random_id");
    assert_eq!(
        ids["provider"],
        "provider[\"registry.terraform.io/hashicorp/random\"]"
    );
    assert_eq!(ids["mode"], "managed");
    let keys: Vec<_> = ids["instances"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["index_key"].clone())
        .collect();
    assert_eq!(keys, [serde_json::json!(0), serde_json::json!(1)], "count");
    let e = resource("null_resource");
    assert_eq!(e["instances"][0]["index_key"], "a", "for_each");
    assert_eq!(
        e["instances"][0]["sensitive_attributes"],
        serde_json::json!([[
            {"type": "get_attr", "value": "triggers"},
            {"type": "index", "value": {"value": "s", "type": "string"}}
        ]]),
        "the configuration's marks, as cty paths"
    );
    assert_eq!(e["instances"][0]["attributes"]["triggers"]["s"], "hunter2");
    let p = resource("random_password");
    assert_eq!(p["instances"][0]["schema_version"], 3);
    assert_eq!(
        p["instances"][0]["sensitive_attributes"],
        serde_json::json!([]),
        "marks the provider schema gives are left out, as Terraform does"
    );
    assert_eq!(
        resource("random_pet")["provider"],
        "provider[\"registry.terraform.io/hashicorp/random\"].two"
    );
    assert_eq!(
        resource("local_sensitive_file")["instances"][0]["sensitive_attributes"],
        serde_json::json!([[{"type": "get_attr", "value": "content"}]]),
        "a schema-sensitive attribute the configuration marks too keeps its mark"
    );
    let password = p["instances"][0]["attributes"]["result"].clone();
    assert_eq!(
        state["outputs"]["pw"],
        serde_json::json!({"value": password, "type": "string", "sensitive": true}),
        "sensitive outputs in plain text"
    );
    assert_eq!(
        state["outputs"]["ids"]["type"],
        serde_json::json!(["tuple", ["string", "string"]])
    );
    assert_eq!(
        state["outputs"]["open"],
        serde_json::json!({"value": "hunter2", "type": "string"}),
        "sensitive as the configuration says, not because the value shows a secret"
    );

    // Imported into a fresh workspace: the same rows and outputs.
    ok(oxid_env(d, &["workspace", "new", "b"], env));
    let env_b = [env, &[("OXID_WORKSPACE", "b")]].concat();
    ok(oxid_env(
        d,
        &["import", "tfstate", "exported.tfstate"],
        &env_b,
    ));
    let (rows_b, _) = rows(&db, "b");
    let addresses = |rows: &[ResourceState]| -> Vec<String> {
        rows.iter().map(|r| r.address.clone()).collect()
    };
    assert_eq!(addresses(&rows_b), addresses(&rows_a));
    assert_eq!(rows_a.len(), 10);
    for (a, b) in rows_a.iter().zip(&rows_b) {
        let at = &a.address;
        assert_eq!(b.resource_type, a.resource_type, "{at}");
        assert_eq!(b.resource_name, a.resource_name, "{at}");
        assert_eq!(b.resource_mode, a.resource_mode, "{at}");
        assert_eq!(b.index_key, a.index_key, "{at}");
        assert_eq!(b.status, a.status, "{at}");
        assert_eq!(b.schema_version, a.schema_version, "{at}");
        assert_eq!(b.private, a.private, "{at}");
        let attrs = |r: &ResourceState| -> serde_json::Value {
            serde_json::from_str(&r.attributes_json).unwrap()
        };
        assert_eq!(attrs(b), attrs(a), "{at}");
        assert_eq!(
            oxid::state::models::provider_instance(&b.provider_source),
            format!("registry.terraform.io/{}", a.provider_source),
            "{at}"
        );
        // Schema marks are not exported (oxid adds them back at the next apply).
        assert!(
            b.sensitive_attrs
                .iter()
                .all(|m| a.sensitive_attrs.contains(m)),
            "{at}: {:?} vs {:?}",
            b.sensitive_attrs,
            a.sensitive_attrs
        );
    }
    // oxid itself hides an output showing a secret (`open`); the export does not.
    let mut expected = outputs_a.clone();
    expected["open"]["sensitive"] = false.into();
    assert_eq!(outputs(d, &env_b), expected);
    assert_eq!(outputs_a.as_object().unwrap().len(), 5, "{outputs_a:#}");
    // Exported again it is the same state.
    let again = oxid_env(d, &["state", "export"], &env_b);
    let again_json = again.stdout.clone();
    ok(again);
    assert_eq!(content(json(&again_json)), content(json(&exported)));
    // No resource changes (oxid itself marks `open` sensitive again: an output change).
    let plan = ok(oxid_env(d, &["plan"], &env_b));
    assert!(
        !plan.contains(" will be ") && !plan.contains(" must be "),
        "{plan}"
    );

    // Terraform and OpenTofu take it over with no changes.
    let checked: Vec<String> = ["terraform", "tofu"]
        .iter()
        .filter_map(|tool| plans_no_changes(tool, d, &exported))
        .collect();
    if checked.is_empty() {
        // Under CI (as `common::pg_url`) the check must run, not pass by skipping.
        let ci = std::env::var("CI").is_ok_and(|v| !v.is_empty() && v != "false");
        assert!(!ci, "neither terraform nor tofu is on PATH under CI");
        eprintln!("skipped: neither terraform nor tofu is on PATH");
    }
    dir
}

fn sqlite(project: &Path) -> Db {
    Db::Sqlite(project.join(".oxid/oxid.db").to_string_lossy().to_string())
}

#[test]
fn export_round_trips_sqlite() {
    export_round_trips(&[], sqlite);
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread")]
async fn export_round_trips_postgres() {
    let Some(url) = common::pg_url() else {
        return;
    };
    let schema = format!("oxid_t_{}", uuid::Uuid::new_v4().simple());
    let (u, s) = (url.clone(), schema.clone());
    tokio::task::spawn_blocking(move || {
        let env = [
            ("OXID_DATABASE_URL", u.as_str()),
            ("OXID_DATABASE_SCHEMA", s.as_str()),
            ("OXID_STATE_ENCRYPTION_KEY", "export-test-key"),
        ];
        let d = export_round_trips(&env, |_| Db::Pg(u.clone(), s.clone()));
        // A sensitive output that cannot be decrypted is refused, not exported empty.
        let wrong = [&env[..2], &[("OXID_STATE_ENCRYPTION_KEY", "wrong-key")]].concat();
        let out = fails(oxid_env(d.path(), &["state", "export"], &wrong));
        assert!(out.contains("cannot decrypt"), "{out}");
    })
    .await
    .unwrap();
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
}

/// A tainted object is exported as `"status": "tainted"` (and imported back as tainted), and
/// an operation started but never saved stops the export, writing nothing.
#[test]
fn export_keeps_tainted_and_refuses_pending_operations() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(
        d.join("main.tf"),
        r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "3.2.4" }
  }
}
resource "null_resource" "a" {}
"#,
    )
    .unwrap();
    ok(oxid_env(d, &["init"], &[]));
    ok(oxid_env(d, &["apply", "--auto-approve"], &[]));

    // A checkout with a lock file but no installed providers: the export warns and keeps the
    // stored marks, contacting no registry (every proxy is unreachable) and leaving the lock
    // file and the provider cache as they are.
    let (providers, aside) = (d.join(".oxid/providers"), d.join("providers-aside"));
    std::fs::rename(&providers, &aside).unwrap();
    let lock = std::fs::read(d.join(".terraform.lock.hcl")).unwrap();
    let offline = [
        ("HTTPS_PROXY", "http://127.0.0.1:9"),
        ("HTTP_PROXY", "http://127.0.0.1:9"),
        ("ALL_PROXY", "http://127.0.0.1:9"),
        ("NO_PROXY", ""),
    ];
    let out = ok(oxid_env(d, &["state", "export"], &offline));
    assert!(out.contains("cannot load the schema of provider"), "{out}");
    assert!(out.contains("not installed"), "{out}");
    assert_eq!(std::fs::read(d.join(".terraform.lock.hcl")).unwrap(), lock);
    let downloaded = std::fs::read_dir(&providers).map_or(0, |dir| dir.count());
    assert_eq!(downloaded, 0, "nothing downloaded");
    let _ = std::fs::remove_dir_all(&providers);
    std::fs::rename(&aside, &providers).unwrap();

    let path = d.join(".oxid/oxid.db");
    let rt = tokio::runtime::Runtime::new().unwrap();
    let b = oxid::state::sqlite::SqliteBackend::open(path.to_str().unwrap()).unwrap();
    let ws = rt.block_on(b.get_workspace("default")).unwrap().unwrap();
    let mut row = rt
        .block_on(b.get_resource(&ws.id, "null_resource.a"))
        .unwrap()
        .unwrap();
    row.status = "tainted".to_string();
    rt.block_on(b.upsert_resource(&row)).unwrap();

    let out = oxid_env(d, &["state", "export"], &[]);
    let state = json(&out.stdout);
    ok(out);
    assert_eq!(state["resources"][0]["instances"][0]["status"], "tainted");
    std::fs::write(d.join("t.tfstate"), serde_json::to_vec(&state).unwrap()).unwrap();
    ok(oxid_env(d, &["workspace", "new", "b"], &[]));
    let b_env = [("OXID_WORKSPACE", "b")];
    ok(oxid_env(d, &["import", "tfstate", "t.tfstate"], &b_env));
    assert_eq!(rows(&sqlite(d), "b").0[0].status, "tainted");
    let plan = ok(oxid_env(d, &["plan"], &b_env));
    assert!(plan.contains("null_resource.a must be replaced"), "{plan}");

    rt.block_on(b.add_pending_op(&PendingOp {
        id: uuid::Uuid::new_v4().to_string(),
        workspace_id: ws.id.clone(),
        run_id: None,
        address: "null_resource.b".to_string(),
        action: "create".to_string(),
        planned_json: None,
        created_at: chrono::Utc::now().to_rfc3339(),
    }))
    .unwrap();
    let default = [("OXID_WORKSPACE", "default")];
    let out = fails(oxid_env(
        d,
        &["state", "export", "-out=x.tfstate"],
        &default,
    ));
    assert!(out.contains("never saved"), "{out}");
    assert!(out.contains("null_resource.b (create)"), "{out}");
    assert!(!d.join("x.tfstate").exists(), "nothing written");
}
