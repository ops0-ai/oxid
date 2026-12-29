//! Design 0010 (15, 18.2), owned by track S3: 0.11.3 and 0.11.4 runners on one database
//! (`OXID_PREV_BIN`, the released 0.11.3 binary; skipped without it): both alternate plan,
//! apply, sync and export on one SQLite file and one PostgreSQL schema, and 0.11.3 refuses a
//! database a newer migration marked.

mod common;
#[path = "common/project.rs"]
mod project;

use std::process::{Command, Output};

use project::{Db, Project};

const ONE: &str = "resource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\n";
const TWO: &str = "resource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\nresource \"terraform_data\" \"b\" {}\n";
const THREE: &str = "resource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\nresource \"terraform_data\" \"b\" {}\nresource \"terraform_data\" \"c\" {}\n";

/// The released 0.11.3 binary, or `None` (skipped).
fn previous() -> Option<String> {
    let Ok(prev) = std::env::var("OXID_PREV_BIN") else {
        eprintln!("skipped: OXID_PREV_BIN unset (the released 0.11.3 binary)");
        return None;
    };
    let version = Command::new(&prev).arg("version").output().unwrap();
    if !String::from_utf8_lossy(&version.stdout).starts_with("oxid v0.11.3") {
        eprintln!("skipped: OXID_PREV_BIN is not oxid 0.11.3");
        return None;
    }
    Some(prev)
}

fn dbs() -> Vec<Db> {
    let mut dbs = vec![Db::Sqlite];
    dbs.extend(Db::pg());
    dbs
}

/// `args` run by the 0.11.3 binary `prev` in `p`, as `p` runs this build.
fn old(prev: &str, p: &Project, args: &[&str]) -> Output {
    let ours = p.cmd(args, &[]);
    let mut cmd = Command::new(prev);
    cmd.current_dir(p.path()).args(ours.get_args());
    for (k, v) in ours.get_envs() {
        match v {
            Some(v) => cmd.env(k, v),
            None => cmd.env_remove(k),
        };
    }
    cmd.output().unwrap()
}

#[test]
fn both_versions_share_one_database() {
    let Some(prev) = previous() else { return };
    for db in dbs() {
        let p = Project::new(&db, ONE);
        project::ok(old(&prev, &p, &["init"]));
        p.ok(&["apply", "-auto-approve"]);
        assert!(project::ok(old(&prev, &p, &["plan"])).contains("No changes"));
        p.write("main.tf", TWO);
        project::ok(old(&prev, &p, &["apply", "-auto-approve"]));
        assert!(p.ok(&["plan"]).contains("No changes"));
        p.write("main.tf", THREE);
        p.ok(&["apply", "-auto-approve"]);
        let listed = project::ok(old(&prev, &p, &["state", "list"]));
        assert!(listed.contains("terraform_data.c"), "{listed}");
        if db.is_pg() {
            // Views this build makes, read by 0.11.3 (the same redaction).
            p.ok(&["state", "setup-query-role"]);
        }
        assert!(
            project::ok(old(&prev, &p, &["query", "SELECT address FROM resources"]))
                .contains("terraform_data.c")
        );
        // Each reads the other's export the same.
        let ours = p.stdout(&["state", "export"]);
        let theirs = String::from_utf8(old(&prev, &p, &["state", "export"]).stdout).unwrap();
        let resources =
            |s: &str| serde_json::from_str::<serde_json::Value>(s).unwrap()["resources"].clone();
        assert_eq!(resources(&ours), resources(&theirs));

        // A mirror of a copy (its own lineage) synced by one and by the other.
        let mut copy: serde_json::Value = serde_json::from_str(&ours).unwrap();
        copy["lineage"] = uuid::Uuid::new_v4().to_string().into();
        let mut m = Project::new(&db, THREE);
        m.write("mirror.tfstate", &copy.to_string());
        project::ok(old(&prev, &m, &["init"]));
        project::ok(old(&prev, &m, &["workspace", "new", "mirror"]));
        m.set_env("OXID_WORKSPACE", "mirror");
        project::ok(old(&prev, &m, &["sync", "mirror.tfstate"]));
        m.ok(&["sync", "mirror.tfstate"]);
        assert!(project::ok(old(&prev, &m, &["plan"])).contains("No changes"));
        assert!(m.ok(&["plan"]).contains("No changes"));
    }
}

/// A database whose newer migration lets 0.11.4 only read is refused by 0.11.3, as any newer
/// database always was.
#[test]
fn previous_refuses_a_marked_database() {
    let Some(prev) = previous() else { return };
    for db in dbs() {
        let p = Project::new(&db, ONE);
        p.ok(&["init"]);
        p.ok(&["apply", "-auto-approve"]);
        let next = oxid::state::migration::LATEST_VERSION + 1;
        let marker = serde_json::json!({
            "oxid_compat": 1, "min_read": env!("CARGO_PKG_VERSION"), "min_write": "99.0.0",
        });
        p.exec(&format!(
            "INSERT INTO schema_migrations (version, applied_at) VALUES ({next}, '2027-01-01T00:00:00Z'); \
             INSERT INTO schema_version (version, applied_at, description) \
             VALUES ({next}, '2027-01-01T00:00:00Z', '{marker}')"
        ));
        let t = project::fails(old(&prev, &p, &["plan"]));
        assert!(t.contains("newer than this oxid"), "{t}");
        assert!(p.ok(&["plan"]).contains("No changes"));
    }
}
