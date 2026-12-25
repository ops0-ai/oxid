//! Sequences of imports, syncs, take-overs, exports and concurrent inits (#84), through the
//! real binary on SQLite and on PostgreSQL (`OXID_TEST_PG_URL`, a schema of its own, dropped
//! at the end). After each sequence: no two rows track one object (type and id), the outputs
//! are the last source state's, no plan destroys an object the source still has, and an
//! export is one OpenTofu takes without `-force` (when `tofu` is installed).

mod common;
#[path = "common/project.rs"]
mod project;

use project::{Db, Project};
use serde_json::{json, Value};

/// A `terraform_data` (built in, no provider download) and an output of it.
const CONFIG: &str = r#"
resource "terraform_data" "cfg" {
  input = { rev = "v1" }
}
output "rev" { value = terraform_data.cfg.output.rev }
"#;

const LINEAGE: &str = "4f1c2b3a-5d6e-4f70-8a91-b2c3d4e5f607";
const ID: &str = "5d1c0d6a-1b7e-2f3b-9a40-6b2f8c1d0e11";

/// A project on `db`; on PostgreSQL with the pgcrypto key sensitive outputs of a plain
/// workspace are stored with.
fn project(db: &Db) -> Project {
    let mut p = Project::new(db, CONFIG);
    if db.is_pg() {
        p.set_env("OXID_STATE_ENCRYPTION_KEY", "import-sequence-test-key");
    }
    p
}

/// A PostgreSQL schema of this file (dropped by `Db`'s drop, a panic included).
fn pg() -> Option<Db> {
    let url = common::pg_url()?;
    let id = &uuid::Uuid::new_v4().simple().to_string()[..12];
    Some(Db::Pg {
        url,
        schema: format!("h112_g1_seq_{id}"),
    })
}

fn instance(id: &str, deposed: Option<&str>) -> Value {
    let rev = json!({ "value": { "rev": "v1" }, "type": ["object", { "rev": "string" }] });
    let mut i = json!({
        "schema_version": 0,
        "attributes": { "id": id, "input": rev, "output": rev, "triggers_replace": null },
        "sensitive_attributes": [],
    });
    if let Some(key) = deposed {
        i["deposed"] = json!(key);
    }
    i
}

/// Terraform state at `serial`: `terraform_data.cfg` (with `count`, as `cfg[0]`), maybe a
/// deposed object of it, and `outputs`.
fn tfstate(serial: u64, count: bool, deposed: bool, outputs: Value) -> String {
    let mut current = instance(ID, None);
    if count {
        current["index_key"] = json!(0);
    }
    let mut instances = vec![current];
    if deposed {
        instances.push(instance(
            "0e0e0e0e-0000-4000-8000-000000000001",
            Some("00000001"),
        ));
    }
    let mut r = json!({
        "mode": "managed", "type": "terraform_data", "name": "cfg",
        "provider": "provider[\"terraform.io/builtin/terraform\"]",
        "instances": instances,
    });
    if count {
        r["each"] = json!("list");
    }
    json!({
        "version": 4, "terraform_version": "1.11.5", "serial": serial, "lineage": LINEAGE,
        "outputs": outputs, "resources": [r],
    })
    .to_string()
}

fn rev_output() -> Value {
    json!({ "rev": { "value": "v1", "type": "string" } })
}

/// The objects tracked more than once, as `type id` (none expected).
fn duplicates(p: &Project, db: &Db) -> Vec<Option<String>> {
    let id = match db.is_pg() {
        true => "(attributes_json->>'id')",
        false => "json_extract(attributes_json, '$.id')",
    };
    p.query(&format!(
        "SELECT resource_type || ' ' || {id} FROM resources
         GROUP BY resource_type, {id} HAVING count(*) > 1"
    ))
}

fn output_names(p: &Project) -> Vec<Option<String>> {
    p.query("SELECT output_name FROM resource_outputs ORDER BY output_name")
}

/// The plan has no changes: nothing the source still has is destroyed or created again.
#[track_caller]
fn no_changes(p: &Project) {
    let plan = p.run(&["plan", "-detailed-exitcode"], &[]);
    assert_eq!(
        plan.status.code(),
        Some(0),
        "the plan changes something:\n{}",
        project::text(&plan)
    );
}

/// `back` pushed over `source` by OpenTofu, without `-force` (skipped without `tofu`).
fn tofu_accepts(source: &str, back: &std::path::Path) {
    let Some(tofu) = project::tofu() else { return };
    let t = tempfile::tempdir().unwrap();
    std::fs::write(t.path().join("main.tf"), CONFIG).unwrap();
    std::fs::write(t.path().join("terraform.tfstate"), source).unwrap();
    project::ok(project::run_tofu(
        &tofu,
        t.path(),
        &["init", "-input=false"],
    ));
    let back = back.to_str().unwrap();
    project::ok(project::run_tofu(&tofu, t.path(), &["state", "push", back]));
    project::ok(project::run_tofu(
        &tofu,
        t.path(),
        &["plan", "-input=false", "-detailed-exitcode"],
    ));
}

// ─── Sequences ───────────────────────────────────────────────────────────────

/// Sync serial n (outputs `rev` and a sensitive `pw`), then n+1 without `pw`; take over and
/// export: `pw` is gone from the mirror and from the export, which OpenTofu takes back.
fn sync_then_take_over_then_export(db: &Db) {
    let p = project(db);
    let both = json!({
        "rev": { "value": "v1", "type": "string" },
        "pw": { "value": "hunter2", "type": "string", "sensitive": true },
    });
    p.write("terraform.tfstate", &tfstate(5, false, false, both));
    p.ok(&["init"]);
    p.ok(&["sync"]);
    assert_eq!(output_names(&p), [Some("pw".into()), Some("rev".into())]);
    let n1 = tfstate(6, false, false, rev_output());
    p.write("terraform.tfstate", &n1);
    p.ok(&["sync"]);
    assert_eq!(output_names(&p), [Some("rev".into())]);
    p.ok(&["apply", "-take-over", "-auto-approve"]);
    assert_eq!(output_names(&p), [Some("rev".into())]);
    no_changes(&p);
    p.ok(&["state", "export", "-out", "back.tfstate"]);
    let back: Value =
        serde_json::from_str(&std::fs::read_to_string(p.join("back.tfstate")).unwrap()).unwrap();
    assert_eq!(back["lineage"], LINEAGE);
    assert!(back["serial"].as_u64().unwrap() > 6, "{back}");
    let names: Vec<&String> = back["outputs"].as_object().unwrap().keys().collect();
    assert_eq!(names, ["rev"], "{back}");
    assert!(duplicates(&p, db).is_empty());
    tofu_accepts(&n1, &p.join("back.tfstate"));
}

#[test]
fn sqlite_sync_then_take_over_then_export() {
    sync_then_take_over_then_export(&Db::Sqlite);
}

#[test]
fn pg_sync_then_take_over_then_export() {
    if let Some(db) = pg() {
        sync_then_take_over_then_export(&db);
    }
}

/// Sync a state with a deposed object, then the next one, whose apply destroyed it: the
/// deposed set follows the source (no planned delete of an object already gone).
fn sync_drops_a_destroyed_deposed_object(db: &Db) {
    let p = project(db);
    p.write("terraform.tfstate", &tfstate(3, false, true, rev_output()));
    p.ok(&["init"]);
    p.ok(&["sync"]);
    let deposed = "SELECT action FROM pending_ops WHERE action = 'deposed'";
    assert_eq!(p.query(deposed).len(), 1);
    p.write("terraform.tfstate", &tfstate(4, false, false, rev_output()));
    p.ok(&["sync"]);
    assert!(p.query(deposed).is_empty());
    no_changes(&p);
    assert!(duplicates(&p, db).is_empty());
}

#[test]
fn sqlite_sync_drops_a_destroyed_deposed_object() {
    sync_drops_a_destroyed_deposed_object(&Db::Sqlite);
}

#[test]
fn pg_sync_drops_a_destroyed_deposed_object() {
    if let Some(db) = pg() {
        sync_drops_a_destroyed_deposed_object(&db);
    }
}

/// Import n, then n+1 where `count` was added (`cfg` is `cfg[0]` now): the re-import is
/// refused (it would track the object twice, and plan to destroy it as `cfg`), naming
/// `oxid sync`; the sync then holds it once, and the plan with `count` has no changes.
fn reimport_after_count_added(db: &Db) {
    let p = project(db);
    p.write("s3.tfstate", &tfstate(3, false, false, rev_output()));
    p.ok(&["init"]);
    p.ok(&["import", "tfstate", "s3.tfstate"]);
    p.write("terraform.tfstate", &tfstate(4, true, false, rev_output()));
    let out = p.fails(&["import", "tfstate", "terraform.tfstate"]);
    assert!(out.contains("`oxid sync`"), "{out}");
    assert_eq!(
        p.query("SELECT address FROM resources"),
        [Some("terraform_data.cfg".into())]
    );
    p.ok(&["sync"]);
    assert_eq!(
        p.query("SELECT address FROM resources"),
        [Some("terraform_data.cfg[0]".into())]
    );
    p.write(
        "main.tf",
        &CONFIG
            .replace("\"cfg\" {", "\"cfg\" {\n  count = 1")
            .replace("cfg.output", "cfg[0].output"),
    );
    no_changes(&p);
    assert!(duplicates(&p, db).is_empty());
}

#[test]
fn sqlite_reimport_after_count_added() {
    reimport_after_count_added(&Db::Sqlite);
}

#[test]
fn pg_reimport_after_count_added() {
    if let Some(db) = pg() {
        reimport_after_count_added(&db);
    }
}

/// Imported, then renamed with a `moved` block: one move, no create or destroy, one row.
fn moved_block_after_import(db: &Db) {
    let p = project(db);
    p.write("s.tfstate", &tfstate(3, false, false, rev_output()));
    p.ok(&["init"]);
    p.ok(&["import", "tfstate", "s.tfstate"]);
    let renamed = CONFIG
        .replace("\"cfg\"", "\"new\"")
        .replace("cfg.output", "new.output");
    p.write(
        "main.tf",
        &format!(
            "{renamed}\nmoved {{\n  from = terraform_data.cfg\n  to   = terraform_data.new\n}}\n"
        ),
    );
    let plan = p.ok(&["plan"]);
    assert!(
        plan.contains("0 to add, 0 to change, 0 to destroy"),
        "{plan}"
    );
    p.ok(&["apply", "-auto-approve"]);
    assert_eq!(
        p.query("SELECT address FROM resources"),
        [Some("terraform_data.new".into())]
    );
    assert!(duplicates(&p, db).is_empty());
}

#[test]
fn sqlite_moved_block_after_import() {
    moved_block_after_import(&Db::Sqlite);
}

#[test]
fn pg_moved_block_after_import() {
    if let Some(db) = pg() {
        moved_block_after_import(&db);
    }
}

/// Import, an apply that destroys the object and drops the output, then the same state
/// imported again: refused (`mirror_workspace`), so the destroyed object is not tracked again
/// and the output not brought back.
fn reimport_into_an_owned_workspace(db: &Db) {
    let p = project(db);
    let s = tfstate(3, false, false, rev_output());
    p.write("s.tfstate", &s);
    p.ok(&["init"]);
    p.ok(&["import", "tfstate", "s.tfstate"]);
    p.write("main.tf", "");
    p.ok(&["apply", "-auto-approve"]);
    assert!(p.query("SELECT address FROM resources").is_empty());
    let out = p.fails(&["import", "tfstate", "s.tfstate"]);
    assert!(out.contains("oxid has written to it since"), "{out}");
    assert!(p.query("SELECT address FROM resources").is_empty());
    assert!(output_names(&p).is_empty());
}

#[test]
fn sqlite_reimport_into_an_owned_workspace() {
    reimport_into_an_owned_workspace(&Db::Sqlite);
}

#[test]
fn pg_reimport_into_an_owned_workspace() {
    if let Some(db) = pg() {
        reimport_into_an_owned_workspace(&db);
    }
}

/// Output of a refusal another run's `init` caused, as a person should see it: the lock is
/// held (retry), or the state belongs to the other workspace. Never a raw database error, nor a
/// refusal naming the workspace being initialized as the one that holds the state.
fn clear_refusal(out: &str, own: &str) -> bool {
    let raw = [
        "constraint",
        "database is locked",
        "Error code",
        "duplicate key",
    ];
    let own_named = out.contains(&format!("already imported as workspace \"{own}\""));
    !raw.iter().any(|r| out.contains(r))
        && !own_named
        && (out.contains("is locked by") || out.contains("already imported as workspace"))
}

fn spawn_init(p: &Project, ws: &str) -> std::process::Child {
    p.cmd(
        &["init"],
        &[("OXID_WORKSPACE", ws), ("TF_WORKSPACE", "default")],
    )
    .stdout(std::process::Stdio::piped())
    .stderr(std::process::Stdio::piped())
    .spawn()
    .unwrap()
}

/// Two `init`s at once adopting one state into two workspaces `a` and `b`: exactly one imports
/// it, one workspace holds the object, and (`strict`) the other is refused clearly.
/// Repeated: the race is not hit every time.
fn inits_adopting_one_lineage(db_of: impl Fn() -> Option<Db>, strict: bool) {
    for _ in 0..4 {
        let Some(db) = db_of() else { return };
        let p = project(&db);
        p.write("terraform.tfstate", &tfstate(3, false, false, rev_output()));
        let (a, b) = (spawn_init(&p, "a"), spawn_init(&p, "b"));
        let outs = [a.wait_with_output().unwrap(), b.wait_with_output().unwrap()];
        let texts: Vec<String> = outs.iter().map(project::text).collect();
        let ok = outs.iter().filter(|o| o.status.success()).count();
        let holders = p.query(
            "SELECT DISTINCT w.name FROM resources r JOIN workspaces w ON w.id = r.workspace_id",
        );
        assert!(ok <= 1 && holders.len() == ok, "{holders:?} {texts:#?}");
        // A loser that saw a raw error retries; then exactly one workspace holds the state.
        if ok == 0 {
            p.ok(&["init"]);
        }
        let holders = p.query(
            "SELECT DISTINCT w.name FROM resources r JOIN workspaces w ON w.id = r.workspace_id",
        );
        assert_eq!(holders.len(), 1, "{holders:?} {texts:#?}");
        assert!(duplicates(&p, &db).is_empty());
        for (o, (t, ws)) in outs.iter().zip(texts.iter().zip(["a", "b"])) {
            if strict && !o.status.success() {
                assert!(clear_refusal(t, ws), "{t}");
            }
        }
    }
}

#[test]
fn sqlite_inits_adopting_one_lineage() {
    inits_adopting_one_lineage(|| Some(Db::Sqlite), false);
}

#[test]
fn pg_inits_adopting_one_lineage() {
    inits_adopting_one_lineage(pg, true);
}

/// New bug: on SQLite a concurrent first `init` fails with a raw error, `UNIQUE constraint
/// failed: workspaces.name` (`create_workspace` is not idempotent there, as PostgreSQL's is
/// since #134) or `database is locked`.
#[test]
fn sqlite_inits_adopting_one_lineage_refuse_clearly() {
    inits_adopting_one_lineage(|| Some(Db::Sqlite), true);
}

/// An `init` of workspace `a` that another `init` (of `b`) overtakes between its lineage and
/// shared-objects checks: refused clearly, naming `b`, and `b` alone holds the state.
#[test]
fn sqlite_init_overtaken_between_its_checks_refuses_clearly() {
    let p = project(&Db::Sqlite);
    p.write("terraform.tfstate", &tfstate(3, false, false, rev_output()));
    let pause = p.path().join("go");
    let a = p
        .cmd(
            &["init"],
            &[
                ("OXID_WORKSPACE", "a"),
                ("TF_WORKSPACE", "default"),
                ("OXID_TEST_FAULT", "pause-between-checks:init"),
                ("OXID_TEST_PAUSE_FILE", pause.to_str().unwrap()),
            ],
        )
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let start = std::time::Instant::now();
    while !pause.with_extension("ready").exists() {
        assert!(
            start.elapsed().as_secs() < 60,
            "init of a never got to its checks"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    project::ok(spawn_init(&p, "b").wait_with_output().unwrap());
    std::fs::write(&pause, "").unwrap();
    let out = project::text(&a.wait_with_output().unwrap());
    assert!(clear_refusal(&out, "a"), "{out}");
    let holders = p.query(
        "SELECT DISTINCT w.name FROM resources r JOIN workspaces w ON w.id = r.workspace_id",
    );
    assert_eq!(holders, vec![Some("b".to_string())]);
}

/// Two first `init`s at once of one workspace adopting the state: one workspace, the object
/// once, and the plan clean; one may be refused (`strict`: clearly, the lock held), and then
/// succeeds when run again.
fn first_inits_of_one_workspace(db_of: impl Fn() -> Option<Db>, strict: bool) {
    for _ in 0..4 {
        let Some(db) = db_of() else { return };
        let p = project(&db);
        p.write("terraform.tfstate", &tfstate(3, false, false, rev_output()));
        let (a, b) = (spawn_init(&p, "default"), spawn_init(&p, "default"));
        let outs = [a.wait_with_output().unwrap(), b.wait_with_output().unwrap()];
        let texts: Vec<String> = outs.iter().map(project::text).collect();
        assert!(outs.iter().any(|o| o.status.success()), "{texts:#?}");
        for (o, t) in outs.iter().zip(&texts) {
            if !o.status.success() {
                assert!(!strict || clear_refusal(t, "default"), "{t}");
                p.ok(&["init"]);
            }
        }
        assert_eq!(p.query("SELECT name FROM workspaces").len(), 1);
        assert_eq!(p.query("SELECT address FROM resources").len(), 1);
        no_changes(&p);
    }
}

#[test]
fn sqlite_first_inits_of_one_workspace() {
    first_inits_of_one_workspace(|| Some(Db::Sqlite), false);
}

#[test]
fn pg_first_inits_of_one_workspace() {
    first_inits_of_one_workspace(pg, true);
}

/// New bug: of two first `init`s of one workspace adopting a state, the one that comes second
/// is refused with "This state ... is already imported as workspace \"default\" ... Use that
/// workspace (`OXID_WORKSPACE=default`)", the workspace it was initializing (its lineage check
/// runs with no workspace to except, read before the other created it), or on SQLite with a
/// raw `database is locked`.
#[test]
fn sqlite_first_inits_of_one_workspace_refuse_clearly() {
    first_inits_of_one_workspace(|| Some(Db::Sqlite), true);
}
