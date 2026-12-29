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

            // A plan reports it; every change there is refused, the destroy's too (a destroy
            // refuses only at the rows it destroys: a create has none), and nothing changes.
            p.ok(&["plan"]);
            let mut refused = vec![&["apply", "-auto-approve"][..]];
            if case.action != "create" {
                refused.push(&["destroy", "-auto-approve"]);
            }
            for args in refused {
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
