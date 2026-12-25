//! Fault-injection races the other files do not reach (#48), on SQLite and PostgreSQL
//! (`OXID_TEST_PG_URL`), and the release build's promise that no fault hook is compiled in.

mod common;
#[path = "common/project.rs"]
mod project;

use project::{Db, Project};
use std::process::Stdio;
use std::time::{Duration, Instant};

fn config(a: &str, b: &str) -> String {
    format!(
        r#"
resource "terraform_data" "a" {{
  input = "{a}"
}}
resource "terraform_data" "b" {{
  input = "{b}"
}}
output "oa" {{
  value = terraform_data.a.output
}}
output "ob" {{
  value = terraform_data.b.output
}}
output "o" {{
  value = "${{terraform_data.a.output}}-${{terraform_data.b.output}}"
}}
"#
    )
}

/// The stored root outputs, `name=value`, by name.
fn stored(p: &Project) -> Vec<Option<String>> {
    p.query("SELECT output_name || '=' || output_value FROM resource_outputs ORDER BY output_name")
}

fn outputs(o: &str, oa: &str, ob: &str) -> Vec<Option<String>> {
    [("o", o), ("oa", oa), ("ob", ob)]
        .iter()
        .map(|(n, v)| Some(format!("{n}=\"{v}\"")))
        .collect()
}

/// Two `-target` applies of different addresses whose outputs are stored in one write: run A
/// changes `a` and pauses before storing outputs (`pause-before-outputs`, until
/// `OXID_TEST_PAUSE_FILE` exists); run B changes `b` and stores `ob` meanwhile. A then stores
/// `oa` without putting back the `ob` it read before B's change (#57: outputs are stored only at
/// the serial they were evaluated at, else evaluated again). `o`, which reads both, is in
/// neither target and stays for the next apply, as OpenTofu does.
fn targeted_runs_feeding_one_output(db: &Db) {
    let p = Project::new(db, &config("a1", "b1"));
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    assert_eq!(stored(&p), outputs("a1-b1", "a1", "b1"));
    p.write("main.tf", &config("a2", "b2"));
    let go = p.join("go");
    let mut a = p
        .cmd(
            &["apply", "-auto-approve", "-target=terraform_data.a"],
            &[
                ("OXID_TEST_FAULT", "pause-before-outputs:run"),
                ("OXID_TEST_PAUSE_FILE", go.to_str().unwrap()),
            ],
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // A's change is committed; its run is still open (paused before its outputs).
    let paused = "SELECT r.id FROM runs r WHERE r.status = 'running' AND EXISTS \
                  (SELECT 1 FROM run_resources x WHERE x.run_id = r.id)";
    let start = Instant::now();
    while p.query(paused).is_empty() {
        if let Some(status) = a.try_wait().unwrap() {
            panic!(
                "run A ended early ({status}): {}",
                project::text(&a.wait_with_output().unwrap())
            );
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "run A never paused"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    p.ok(&["apply", "-auto-approve", "-target=terraform_data.b"]);
    assert_eq!(stored(&p), outputs("a1-b1", "a1", "b2"));
    std::fs::write(&go, "").unwrap();
    let out = a.wait_with_output().unwrap();
    assert!(out.status.success(), "{}", project::text(&out));
    assert_eq!(
        stored(&p),
        outputs("a1-b1", "a2", "b2"),
        "{}",
        project::text(&out)
    );
    // Only `o` is left to store.
    let plan = p.run(&["plan", "-detailed-exitcode"], &[]);
    let text = project::text(&plan);
    assert_eq!(plan.status.code(), Some(2), "{text}");
    assert!(text.contains("~ o  = \"a1-b1\" -> \"a2-b2\""), "{text}");
    p.ok(&["apply", "-auto-approve"]);
    assert_eq!(stored(&p), outputs("a2-b2", "a2", "b2"));
}

#[test]
fn targeted_runs_feeding_one_output_sqlite() {
    targeted_runs_feeding_one_output(&Db::Sqlite);
}

#[test]
fn targeted_runs_feeding_one_output_postgres() {
    if let Some(db) = Db::pg() {
        targeted_runs_feeding_one_output(&db);
    }
}

/// The fault hooks are read in debug builds only: a release build (`cargo test --release`, as
/// CI's build job runs this test) ignores `OXID_TEST_FAULT` and never kills itself.
#[test]
fn fault_hooks_are_debug_only() {
    // The children of the other tests here clear it (`Project::cmd`).
    std::env::set_var("OXID_TEST_FAULT", "kill-at:op:step,fail-renew:run");
    assert_eq!(
        oxid::executor::test_fault("kill-at", "op:step"),
        cfg!(debug_assertions)
    );
    assert_eq!(
        oxid::executor::test_fault("fail-renew", "run"),
        cfg!(debug_assertions)
    );
    if !cfg!(debug_assertions) {
        oxid::executor::kill_at("op", "step");
    }
    std::env::remove_var("OXID_TEST_FAULT");
}
