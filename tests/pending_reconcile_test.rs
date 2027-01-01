//! Recovery (design 0010, 10.1-10.3, 18.1 M5.2): an apply killed at each provider-call boundary
//! (`OXID_TEST_FAULT=kill-before-apply` and `kill-after-apply`) of a create, an update and a
//! delete leaves its address quarantined: plan, apply and destroy refuse it (`quarantined`)
//! until `oxid state pending reconcile` reads the object back and records the person's choice,
//! in one transaction. On SQLite and PostgreSQL (`OXID_TEST_PG_URL`).
// Unix only: a killed run's locks are reaped before their lease ends only on Unix.
#![cfg(unix)]

mod common;
#[path = "common/project.rs"]
mod project;

use project::{Db, Project};

/// The lock lease here: a dead holder of this host is reaped after three tenths of it.
const LOCK_TTL: &str = "10";

fn wait_for_reaping() {
    std::thread::sleep(std::time::Duration::from_millis(3500));
}

fn config(names: &[(&str, &str)]) -> String {
    names
        .iter()
        .map(|(n, input)| {
            format!("resource \"terraform_data\" \"{n}\" {{\n  input = \"{input}\"\n}}\n")
        })
        .collect()
}

fn inspect(p: &Project) -> (Option<i32>, serde_json::Value) {
    let o = p.run(&["state", "pending", "inspect", "-json"], &[]);
    let doc =
        serde_json::from_slice(&o.stdout).unwrap_or_else(|e| panic!("{e}: {}", project::text(&o)));
    (o.status.code(), doc)
}

fn rows(p: &Project) -> Vec<Option<String>> {
    p.query("SELECT address FROM resources ORDER BY address")
}

/// A project with `a`, `b` and `c` applied.
fn applied(db: &Db) -> Project {
    let mut p = Project::new(db, &config(&[("a", "1"), ("b", "1"), ("c", "1")]));
    p.set_env("OXID_TEST_LOCK_TTL_SECS", LOCK_TTL);
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p
}

struct Case {
    /// The configuration whose apply is killed at `terraform_data.b` (or `d`, a create).
    config: &'static [(&'static str, &'static str)],
    address: &'static str,
    action: &'static str,
    /// The choice that resolves it.
    flag: &'static str,
    /// What the read finds: `false` for a create, whose id never came back.
    readable: bool,
}

const CASES: &[Case] = &[
    Case {
        config: &[("a", "1"), ("b", "1"), ("c", "1"), ("d", "1")],
        address: "terraform_data.d",
        action: "create",
        flag: "-absent",
        readable: false,
    },
    Case {
        config: &[("a", "1"), ("b", "2"), ("c", "1")],
        address: "terraform_data.b",
        action: "update",
        flag: "-accept-read",
        readable: true,
    },
    Case {
        config: &[("a", "1"), ("c", "1")],
        address: "terraform_data.b",
        action: "delete",
        flag: "-keep-state",
        readable: true,
    },
];

fn every_boundary(db: &Db) {
    for case in CASES {
        for fault in ["kill-before-apply", "kill-after-apply"] {
            let at = format!("{} killed at {fault}", case.action);
            let p = applied(db);
            let before = rows(&p);
            p.write("main.tf", &config(case.config));
            let killed = p.run(
                &["apply", "-auto-approve", "-parallelism=1"],
                &[("OXID_TEST_FAULT", &format!("{fault}:{}", case.address))],
            );
            assert_eq!(
                killed.status.code(),
                None,
                "{at}: {}",
                project::text(&killed)
            );
            // Its run may still be going: reconcile refuses, never forces its locks.
            let early = p.run(
                &["state", "pending", "reconcile", case.address, "-absent"],
                &[],
            );
            let text = project::text(&early);
            assert!(
                !early.status.success() && text.contains("may still be going"),
                "{at}: {text}"
            );
            wait_for_reaping();

            let (code, doc) = inspect(&p);
            assert_eq!(code, Some(2), "{at}: {doc}");
            let ops = doc["operations"].as_array().unwrap();
            let op = ops
                .iter()
                .find(|o| o["address"] == case.address)
                .unwrap_or_else(|| panic!("{at}: {doc}"));
            assert_eq!(op["action"], case.action, "{at}");
            assert_eq!(op["state"], "unknown", "{at}");
            assert_eq!(op["quarantined"], true, "{at}");

            // Every change there is refused, a plan's and a full destroy's too (a create in
            // its scope included: destroying the rest would orphan what it made), and nothing
            // changes.
            for args in [
                &["plan"][..],
                &["plan", "--destroy"],
                &["apply", "-auto-approve"],
                &["destroy", "-auto-approve"],
            ] {
                let o = p.run(args, &[]);
                let text = project::text(&o);
                assert!(
                    !o.status.success()
                        && text.contains("never saved its outcome")
                        && text.contains(&format!("oxid state pending reconcile {}", case.address)),
                    "{at}: {args:?}: {text}"
                );
            }
            assert_eq!(rows(&p).len(), before.len(), "{at}");
            // An excluded create is out of the destroy's scope: not refused for it.
            if case.action == "create" {
                let exclude = format!("-exclude={}", case.address);
                p.ok(&["plan", "--destroy", &exclude]);
            }

            // Shown only (exit 2), then the choice is recorded.
            let shown = p.run(
                &["state", "pending", "reconcile", case.address, "-json"],
                &[],
            );
            assert_eq!(
                shown.status.code(),
                Some(2),
                "{at}: {}",
                project::text(&shown)
            );
            let doc: serde_json::Value = serde_json::from_slice(&shown.stdout).unwrap();
            assert_eq!(doc["readable"], case.readable, "{at}: {doc}");
            assert!(doc["resolved"].is_null(), "{at}");
            // A choice the read does not allow is refused.
            let wrong = match case.readable {
                true => "-absent",
                false => "-accept-read",
            };
            let o = p.run(&["state", "pending", "reconcile", case.address, wrong], &[]);
            assert!(!o.status.success(), "{at}: {}", project::text(&o));
            let o = p.run(
                &[
                    "state",
                    "pending",
                    "reconcile",
                    case.address,
                    case.flag,
                    "-json",
                ],
                &[],
            );
            assert!(o.status.success(), "{at}: {}", project::text(&o));
            let doc: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
            assert_eq!(
                doc["resolved"],
                case.flag.trim_start_matches('-').replace('-', "_"),
                "{at}"
            );
            assert_eq!(
                p.query(&format!(
                    "SELECT CAST(count(*) AS TEXT) FROM pending_ops WHERE address = '{}'",
                    case.address
                )),
                [Some("0".to_string())],
                "{at}"
            );
            let (code, doc) = inspect(&p);
            assert_eq!(code, Some(0), "{at}: {doc}");

            // The quarantine is lifted: the apply finishes the change.
            p.ok(&["apply", "-auto-approve"]);
            let plan = p.run(&["plan", "-detailed-exitcode"], &[]);
            assert_eq!(
                plan.status.code(),
                Some(0),
                "{at}: {}",
                project::text(&plan)
            );
            let want: Vec<Option<String>> = (case.config.iter())
                .map(|(n, _)| Some(format!("terraform_data.{n}")))
                .collect();
            assert_eq!(rows(&p), want, "{at}");
            assert_eq!(
                p.query("SELECT CAST(count(*) AS TEXT) FROM resource_locks"),
                [Some("0".to_string())],
                "{at}"
            );
        }
    }
}

#[test]
fn every_boundary_sqlite() {
    every_boundary(&Db::Sqlite);
}

#[test]
fn every_boundary_postgres() {
    if let Some(db) = Db::pg() {
        every_boundary(&db);
    }
}

/// The run records `state pending reconcile`; agents may inspect but not reconcile.
fn agents_and_runs(db: &Db) {
    let p = applied(db);
    p.write("main.tf", &config(&[("a", "1"), ("b", "2"), ("c", "1")]));
    let fault = ("OXID_TEST_FAULT", "kill-after-apply:terraform_data.b");
    let killed = p.run(&["apply", "-auto-approve"], &[fault]);
    assert_eq!(killed.status.code(), None, "{}", project::text(&killed));
    wait_for_reaping();
    let agent = [("OXID_AGENT_ID", "test-agent")];
    let o = p.run(&["state", "pending", "inspect"], &agent);
    assert_eq!(o.status.code(), Some(2), "{}", project::text(&o));
    let o = p.run(
        &[
            "state",
            "pending",
            "reconcile",
            "terraform_data.b",
            "-accept-read",
        ],
        &agent,
    );
    assert!(
        !o.status.success() && project::text(&o).contains("is for a human to run"),
        "{}",
        project::text(&o)
    );
    p.ok(&[
        "state",
        "pending",
        "reconcile",
        "terraform_data.b",
        "-keep-state",
    ]);
    assert_eq!(
        p.query(
            "SELECT status FROM runs WHERE operation = 'state pending reconcile' \
             ORDER BY started_at"
        ),
        [Some("succeeded".to_string())]
    );
    // Nothing left: says so, writes nothing.
    let o = p.ok(&["state", "pending", "reconcile", "terraform_data.b"]);
    assert!(o.contains("nothing to reconcile"), "{o}");
}

#[test]
fn agents_and_runs_sqlite() {
    agents_and_runs(&Db::Sqlite);
}

#[test]
fn agents_and_runs_postgres() {
    if let Some(db) = Db::pg() {
        agents_and_runs(&db);
    }
}

/// A crashed run's journal row, written by hand: (address, action, planned JSON, run id). The
/// run is not recorded, so the row is quarantined.
fn journal(p: &Project, address: &str, action: &str, planned: Option<&str>, run: &str) {
    let ws = p.query("SELECT id FROM workspaces")[0].clone().unwrap();
    let planned = planned.map_or("NULL".to_string(), |j| {
        format!("'{}'", j.replace('\'', "''"))
    });
    p.exec(&format!(
        "INSERT INTO pending_ops (id, workspace_id, run_id, address, action, planned_json, \
         created_at) VALUES ('{}', '{ws}', '{run}', '{address}', '{action}', {planned}, \
         '2026-12-2{}T00:00:00Z')",
        uuid::Uuid::new_v4(),
        p.query("SELECT CAST(count(*) AS TEXT) FROM pending_ops")[0]
            .as_deref()
            .unwrap_or("0")
    ));
}

fn reconcile(p: &Project, address: &str, flag: &str) -> (bool, String) {
    let o = p.run(&["state", "pending", "reconcile", address, flag], &[]);
    (o.status.success(), project::text(&o))
}

/// A crashed create_before_destroy replacement (`replace-create`): its row is the old object,
/// which is live, so `-absent` keeps it (it says nothing of the new one), and the next apply
/// replaces it again.
fn crashed_cbd_replacement(db: &Db) {
    let cbd = |t: &str| {
        format!(
            "resource \"terraform_data\" \"r\" {{\n  triggers_replace = \"{t}\"\n  lifecycle {{ \
             create_before_destroy = true }}\n}}\n"
        )
    };
    let mut p = Project::new(db, &cbd("1"));
    p.set_env("OXID_TEST_LOCK_TTL_SECS", LOCK_TTL);
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    let old = p.query("SELECT attributes_json FROM resources");
    p.write("main.tf", &cbd("2"));
    let killed = p.run(
        &["apply", "-auto-approve"],
        &[("OXID_TEST_FAULT", "kill-after-apply:terraform_data.r")],
    );
    assert_eq!(killed.status.code(), None, "{}", project::text(&killed));
    wait_for_reaping();
    let actions = p.query("SELECT action FROM pending_ops");
    assert_eq!(actions, [Some("replace-create".to_string())]);
    let (ok, text) = reconcile(&p, "terraform_data.r", "-accept-read");
    assert!(!ok && text.contains("cannot be read"), "{text}");
    let (ok, text) = reconcile(&p, "terraform_data.r", "-absent");
    assert!(ok && text.contains("could not check"), "{text}");
    assert_eq!(
        p.query("SELECT attributes_json FROM resources"),
        old,
        "the old row is kept"
    );
    p.ok(&["apply", "-auto-approve"]);
    let plan = p.run(&["plan", "-detailed-exitcode"], &[]);
    assert_eq!(plan.status.code(), Some(0), "{}", project::text(&plan));
}

#[test]
fn crashed_cbd_replacement_sqlite() {
    crashed_cbd_replacement(&Db::Sqlite);
}

#[test]
fn crashed_cbd_replacement_postgres() {
    if let Some(db) = Db::pg() {
        crashed_cbd_replacement(&db);
    }
}

/// A replace-destroy whose old object the read finds: `-accept-read` keeps it as a deposed
/// object, which the next apply destroys; `-keep-state` and `-absent` are refused.
fn replace_destroy_found(db: &Db) {
    let p = applied(db);
    let old = p.query("SELECT attributes_json FROM resources WHERE address = 'terraform_data.a'")
        [0]
    .clone()
    .unwrap();
    journal(
        &p,
        "terraform_data.a",
        "replace-destroy",
        Some(&old),
        "r-gone",
    );
    for flag in ["-keep-state", "-absent"] {
        let (ok, text) = reconcile(&p, "terraform_data.a", flag);
        assert!(!ok && text.contains("still exists"), "{flag}: {text}");
    }
    let (ok, text) = reconcile(&p, "terraform_data.a", "-accept-read");
    assert!(ok && text.contains("deposed"), "{text}");
    assert_eq!(
        p.query("SELECT action FROM pending_ops"),
        [Some("deposed".to_string())]
    );
    let plan = p.ok(&["plan"]);
    assert!(plan.contains("terraform_data.a"), "{plan}");
    p.ok(&["apply", "-auto-approve"]);
    assert!(p.query("SELECT action FROM pending_ops").is_empty());
    assert_eq!(rows(&p).len(), 3);
}

#[test]
fn replace_destroy_found_sqlite() {
    replace_destroy_found(&Db::Sqlite);
}

#[test]
fn replace_destroy_found_postgres() {
    if let Some(db) = Db::pg() {
        replace_destroy_found(&db);
    }
}

/// Several unfinished operations at one address: only `-accept-read` is allowed, one at a time,
/// and the message counts what is left.
fn several_rows(db: &Db) {
    let p = applied(db);
    journal(&p, "terraform_data.a", "update", None, "r-one");
    journal(&p, "terraform_data.a", "delete", None, "r-two");
    let o = p.run(
        &["state", "pending", "reconcile", "terraform_data.a", "-json"],
        &[],
    );
    let doc: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["operations"].as_array().map(Vec::len), Some(2), "{doc}");
    for flag in ["-keep-state", "-absent"] {
        let (ok, text) = reconcile(&p, "terraform_data.a", flag);
        assert!(
            !ok && text.contains("2 unfinished operations"),
            "{flag}: {text}"
        );
    }
    let (ok, text) = reconcile(&p, "terraform_data.a", "-accept-read");
    assert!(
        ok && text.contains("1 unfinished operation(s) remain"),
        "{text}"
    );
    let (ok, text) = reconcile(&p, "terraform_data.a", "-keep-state");
    assert!(ok && text.contains("quarantine is lifted"), "{text}");
    assert_eq!(rows(&p).len(), 3);
}

#[test]
fn several_rows_sqlite() {
    several_rows(&Db::Sqlite);
}

#[test]
fn several_rows_postgres() {
    if let Some(db) = Db::pg() {
        several_rows(&db);
    }
}

/// An update whose object is gone when read back (`local_file`, the file deleted): `-absent`
/// removes the row, `-accept-read` is refused; an errored file of the run blocks `-absent`.
fn gone(db: &Db) {
    let tf = |c: &str| {
        format!(
            "terraform {{\n  required_providers {{\n    local = {{ source = \"hashicorp/local\", \
             version = \"2.5.3\" }}\n  }}\n}}\nresource \"local_file\" \"f\" {{\n  filename = \
             \"${{path.module}}/f.txt\"\n  content  = \"{c}\"\n}}\n"
        )
    };
    let mut p = Project::new(db, &tf("1"));
    p.set_env("OXID_TEST_LOCK_TTL_SECS", LOCK_TTL);
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    let id = p.query("SELECT attributes_json FROM resources")[0]
        .clone()
        .unwrap();
    std::fs::remove_file(p.join("f.txt")).unwrap();
    journal(&p, "local_file.f", "update", Some(&id), "r-gone");
    // Its run's errored file may hold the object: recover first.
    std::fs::write(p.join(".oxid/errored-r-gone.json"), "{}").unwrap();
    let (ok, text) = reconcile(&p, "local_file.f", "-absent");
    assert!(!ok && text.contains("oxid state recover"), "{text}");
    std::fs::remove_file(p.join(".oxid/errored-r-gone.json")).unwrap();
    let o = p.run(
        &["state", "pending", "reconcile", "local_file.f", "-json"],
        &[],
    );
    let doc: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert!(doc["readable"] == true && doc["read"].is_null(), "{doc}");
    let (ok, text) = reconcile(&p, "local_file.f", "-accept-read");
    assert!(!ok && text.contains("found no object"), "{text}");
    let (ok, text) = reconcile(&p, "local_file.f", "-absent");
    assert!(ok && text.contains("its row is removed"), "{text}");
    assert!(rows(&p).is_empty());
    p.ok(&["apply", "-auto-approve"]);
    assert!(p.join("f.txt").exists());
}

#[test]
fn gone_sqlite() {
    gone(&Db::Sqlite);
}

#[test]
fn gone_postgres() {
    if let Some(db) = Db::pg() {
        gone(&db);
    }
}

/// Reconcile shows the stored row, plan and read with sensitive values masked.
fn masked(db: &Db) {
    const CANARY: &str = "canary-reconcile-7f3a";
    let tf = "variable \"pw\" {\n  type      = string\n  sensitive = true\n}\n\
              resource \"terraform_data\" \"s\" {\n  input = var.pw\n}\n";
    let mut p = Project::new(db, tf);
    p.set_env("TF_VAR_pw", CANARY);
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    let stored = p.query("SELECT attributes_json FROM resources")[0]
        .clone()
        .unwrap();
    journal(&p, "terraform_data.s", "update", Some(&stored), "r-gone");
    let o = p.run(&["state", "pending", "reconcile", "terraform_data.s"], &[]);
    let text = project::text(&o);
    assert_eq!(o.status.code(), Some(2), "{text}");
    assert!(
        !text.contains(CANARY) && text.contains("(sensitive value)"),
        "{text}"
    );
    let o = p.run(
        &["state", "pending", "reconcile", "terraform_data.s", "-json"],
        &[],
    );
    assert!(!String::from_utf8_lossy(&o.stdout).contains(CANARY));
}

#[test]
fn masked_sqlite() {
    masked(&Db::Sqlite);
}

#[test]
fn masked_postgres() {
    if let Some(db) = Db::pg() {
        masked(&db);
    }
}
