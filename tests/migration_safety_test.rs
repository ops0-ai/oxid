//! Moving state between Terraform and oxid without losing a write, through the real binary on
//! SQLite and PostgreSQL (`OXID_TEST_PG_URL`, own schema): `state export` keeps a `sync` mirror a
//! mirror, and `state export` and `apply -take-over` read the state the configuration's backend
//! holds now (where `tofu state push` writes) and refuse when oxid has not seen it, failing
//! closed when it cannot tell (`-force` goes ahead, for a human only). S3 settings cases are in
//! `backend_import/s3.rs`.

mod common;
#[path = "common/project.rs"]
mod project;

use project::{Db, Project};

const ONE: &str = "resource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\n";
const TWO: &str = "resource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\nresource \"terraform_data\" \"b\" {}\n";
const REFUSED: &str = "was written after oxid last read it";

/// Terraform state of [`ONE`], applied and exported by oxid (OpenTofu's format).
fn tfstate() -> String {
    let maker = Project::new(&Db::Sqlite, ONE);
    maker.ok(&["init"]);
    maker.ok(&["apply", "-auto-approve"]);
    maker.stdout(&["state", "export"])
}

/// `json` after a teammate's Terraform apply: serial up by one, one more resource.
fn teammate_write(json: &str) -> String {
    let mut v: serde_json::Value = serde_json::from_str(json).unwrap();
    v["serial"] = (v["serial"].as_u64().unwrap() + 1).into();
    let mut extra = v["resources"][0].clone();
    extra["name"] = "teammate".into();
    v["resources"].as_array_mut().unwrap().push(extra);
    serde_json::to_string_pretty(&v).unwrap()
}

/// `json` after a teammate's in-place update: serial up by one, an attribute changed.
fn teammate_update(json: &str) -> String {
    let mut v: serde_json::Value = serde_json::from_str(json).unwrap();
    v["serial"] = (v["serial"].as_u64().unwrap() + 1).into();
    v["resources"][0]["instances"][0]["attributes"]["input"] =
        serde_json::json!({ "value": "changed by a teammate", "type": "string" });
    serde_json::to_string_pretty(&v).unwrap()
}

fn serial(json: &str) -> u64 {
    serde_json::from_str::<serde_json::Value>(json).unwrap()["serial"]
        .as_u64()
        .unwrap()
}

fn dbs() -> Vec<Db> {
    let mut dbs = vec![Db::Sqlite];
    dbs.extend(Db::pg());
    dbs
}

#[test]
fn export_keeps_a_mirror_a_mirror() {
    for db in dbs() {
        let p = Project::new(&db, ONE);
        p.write("terraform.tfstate", &tfstate());
        p.ok(&["sync", "terraform.tfstate"]);
        p.write("main.tf", TWO);
        let t = p.fails(&["apply", "-auto-approve"]);
        assert!(t.contains("oxid apply -take-over"), "{t}");
        p.ok(&["state", "export", "-out=x.tfstate"]);
        p.stdout(&["state", "export"]);
        // Still a mirror: written by sync only.
        let t = p.fails(&["apply", "-auto-approve"]);
        assert!(t.contains("oxid apply -take-over"), "{t}");
        p.ok(&["sync", "terraform.tfstate"]);
        p.ok(&["apply", "-auto-approve", "-take-over"]);
    }
}

#[test]
fn export_and_take_over_refuse_a_newer_terraform_write() {
    for db in dbs() {
        let p = Project::new(&db, ONE);
        let imported = tfstate();
        p.write("terraform.tfstate", &imported);
        p.ok(&["init"]);
        // Nothing written since the import: exported, one serial above it (tofu's own push
        // guard still refuses this export over a later apply).
        let first = p.stdout(&["state", "export"]);
        assert_eq!(serial(&first), serial(&imported) + 1);
        // An in-place update, then an apply that adds a resource: both refused.
        for theirs in [teammate_update(&imported), teammate_write(&imported)] {
            p.write("terraform.tfstate", &theirs);
            let t = p.fails(&["state", "export"]);
            assert!(
                t.contains(REFUSED)
                    && t.contains(&format!(
                        "serial is {} now, above the {}",
                        serial(&imported) + 1,
                        serial(&imported)
                    ))
                    && t.contains("-force"),
                "{t}"
            );
            let t = p.fails(&["apply", "-auto-approve", "-take-over"]);
            assert!(t.contains(REFUSED), "{t}");
            assert_eq!(
                std::fs::read_to_string(p.join("terraform.tfstate")).unwrap(),
                theirs
            );
        }
        // -force goes ahead; a human only.
        let t = text(&p.run(&["state", "export", "-force"], &[("OXID_AGENT_ID", "bot")]));
        assert!(t.contains("is for a human to run"), "{t}");
        let ours = p.stdout(&["state", "export", "-force"]);
        // Pushed: the backend holds exactly what oxid exports, so the next export passes.
        p.write("terraform.tfstate", &ours);
        p.stdout(&["state", "export"]);
        // After more oxid work, oxid cannot tell its pushed export from a teammate's: -force.
        p.ok(&["apply", "-auto-approve", "-take-over", "-force"]);
        p.write("main.tf", TWO);
        p.ok(&["apply", "-auto-approve"]);
        let t = p.fails(&["state", "export"]);
        assert!(t.contains(REFUSED), "{t}");
        // Another lineage there is refused as well.
        let lineage = serde_json::from_str::<serde_json::Value>(&ours).unwrap()["lineage"]
            .as_str()
            .unwrap()
            .to_string();
        p.write(
            "terraform.tfstate",
            &ours.replace(&lineage, "00000000-0000-0000-0000-000000000000"),
        );
        let t = p.fails(&["state", "export"]);
        assert!(t.contains("its lineage is 00000000-"), "{t}");
        // A lower serial (a restored backup) is not the state oxid read either.
        let mut older: serde_json::Value = serde_json::from_str(&imported).unwrap();
        older["serial"] = (serial(&imported) - 1).into();
        p.write("terraform.tfstate", &older.to_string());
        let t = p.fails(&["state", "export"]);
        assert!(t.contains("below the"), "{t}");
        // Another Terraform workspace selected: `tofu state push` would write there.
        p.write("terraform.tfstate", &imported);
        std::fs::create_dir_all(p.join(".terraform")).unwrap();
        p.write(".terraform/environment", "other");
        let t = p.fails(&["state", "export"]);
        assert!(
            t.contains("Terraform workspace \"other\" is selected")
                && t.contains("`tofu workspace select default`")
                && !t.contains("Pass -force to go ahead"),
            "{t}"
        );
        // TF_WORKSPACE too, with OXID_WORKSPACE naming where oxid's state is.
        std::fs::remove_file(p.join(".terraform/environment")).unwrap();
        let env = [("TF_WORKSPACE", "other"), ("OXID_WORKSPACE", "default")];
        let t = text(&p.run(&["state", "export"], &env));
        assert!(
            t.contains("Terraform workspace \"other\" is selected"),
            "{t}"
        );
    }
}

/// `tofu state pull | oxid sync -` records no place to read again: the check reads what the
/// configuration names (here the local state file), which the teammate's apply changed.
#[test]
fn stdin_import_checks_the_configured_state() {
    for db in dbs() {
        let p = Project::new(&db, ONE);
        let imported = tfstate();
        p.write("terraform.tfstate", &imported);
        let mut sync = p.cmd(&["sync", "-"], &[]);
        sync.stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        let mut child = sync.spawn().unwrap();
        use std::io::Write;
        child
            .stdin
            .take()
            .unwrap()
            .write_all(imported.as_bytes())
            .unwrap();
        project::ok(child.wait_with_output().unwrap());
        p.stdout(&["state", "export"]);
        p.write("terraform.tfstate", &teammate_write(&imported));
        let t = p.fails(&["state", "export"]);
        assert!(t.contains(REFUSED), "{t}");
    }
}

/// A snapshot file synced in a directory whose configuration names no state there: oxid
/// cannot see the live state, so it refuses unless -force.
#[test]
fn snapshot_sync_is_refused_unless_forced() {
    for db in dbs() {
        let p = Project::new(&db, ONE);
        p.write("snapshot.json", &tfstate());
        p.ok(&["sync", "snapshot.json"]);
        let t = p.fails(&["state", "export"]);
        assert!(
            t.contains("There is no Terraform state at")
                && t.contains("Compare the serials by hand"),
            "{t}"
        );
        p.stdout(&["state", "export", "-force"]);
    }
}

/// Imported from the local file, then moved by `tofu init -migrate-state` to another path, where
/// a teammate applied: the check reads the new path.
#[test]
fn moved_local_state_is_checked_where_it_is_now() {
    for db in dbs() {
        let p = Project::new(&db, ONE);
        let imported = tfstate();
        p.write("terraform.tfstate", &imported);
        p.ok(&["init"]);
        p.write(
            "main.tf",
            &format!("terraform {{\n  backend \"local\" {{\n    path = \"moved.tfstate\"\n  }}\n}}\n{ONE}"),
        );
        p.write("moved.tfstate", &teammate_write(&imported));
        let t = p.fails(&["state", "export"]);
        assert!(t.contains(REFUSED) && t.contains("moved.tfstate"), "{t}");
        // Moved and nothing there: refused too, oxid holds a serial it cannot see.
        std::fs::remove_file(p.join("moved.tfstate")).unwrap();
        let t = p.fails(&["state", "export"]);
        assert!(t.contains("There is no Terraform state at"), "{t}");
    }
}

/// Settings given with -backend-config are not kept, so oxid cannot read the live state again.
#[test]
fn partial_backend_config_is_refused_unless_forced() {
    for db in dbs() {
        let p = Project::new(
            &db,
            &format!("terraform {{\n  backend \"local\" {{}}\n}}\n{ONE}"),
        );
        p.write("custom.tfstate", &tfstate());
        p.ok(&["init", "-backend-config=path=custom.tfstate"]);
        let t = p.fails(&["state", "export"]);
        assert!(
            t.contains("-backend-config settings, which oxid does not keep"),
            "{t}"
        );
        p.stdout(&["state", "export", "-force"]);
    }
}

/// OpenTofu's own guard still works after oxid applied: the export is one serial above the state
/// the backend holds (not above oxid's own serial), so a tofu apply between export and push makes
/// `tofu state push` refuse it; with no apply in between, the push goes through.
#[test]
fn tofu_push_refuses_an_export_older_than_a_tofu_apply() {
    let Some(tofu) = project::tofu() else {
        return;
    };
    for teammate in [true, false] {
        let p = Project::new(&Db::Sqlite, ONE);
        let tf = |args: &[&str]| project::run_tofu(&tofu, p.path(), args);
        project::ok(tf(&["init", "-input=false"]));
        project::ok(tf(&["apply", "-auto-approve"]));
        p.ok(&["init"]);
        // oxid writes since the import: its own serial is above the backend's now.
        p.write("main.tf", &ONE.replace("\"x\"", "\"y\""));
        p.ok(&["apply", "-auto-approve"]);
        p.ok(&["state", "export", "-out=oxid.tfstate"]);
        if teammate {
            p.write("main.tf", &ONE.replace("\"x\"", "\"z\""));
            project::ok(tf(&["apply", "-auto-approve"]));
        }
        let o = tf(&["state", "push", "oxid.tfstate"]);
        match teammate {
            true => assert!(!o.status.success(), "tofu pushed it:\n{}", text(&o)),
            false => {
                project::ok(o);
                let o = tf(&["plan", "-detailed-exitcode", "-input=false"]);
                assert_eq!(o.status.code(), Some(0), "{}", text(&o));
            }
        }
    }
}

fn text(o: &std::process::Output) -> String {
    project::text(o)
}

/// Patch releases add no schema migration number, so 0.11.2, 0.11.3 and 0.11.4 runners keep
/// sharing one database (design 0009, 14). 0.11.4's write functions are version 4: new
/// functions only, every version 3 signature kept (design 0010, 4.5).
#[test]
fn test_schema_numbers_stay_those_of_0_11_2() {
    use oxid::state::migration::{LATEST_VERSION, SQLITE_MIGRATIONS};
    assert_eq!(LATEST_VERSION, 13);
    assert_eq!(SQLITE_MIGRATIONS.last().map(|m| m.0), Some(13));
    #[cfg(feature = "postgres")]
    {
        use oxid::state::postgres_schema::{PG_FUNCTIONS_VERSION, PG_MIGRATIONS};
        assert_eq!(PG_MIGRATIONS.last().map(|m| m.0), Some(13));
        assert_eq!(PG_FUNCTIONS_VERSION, 4);
    }
}
