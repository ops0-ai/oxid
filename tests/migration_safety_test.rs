//! Moving state between Terraform and oxid without losing a write, through the real binary on
//! SQLite and PostgreSQL (`OXID_TEST_PG_URL`, own schema): `state export` keeps a `sync` mirror a
//! mirror, and `state export` and `apply -take-over` refuse when the Terraform state they came
//! from was written after oxid last read it (`-force` goes ahead). The S3 case is in
//! `backend_import/s3.rs`.

mod common;
#[path = "common/project.rs"]
mod project;

use project::{Db, Project};

const ONE: &str = "resource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\n";
const TWO: &str = "resource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\nresource \"terraform_data\" \"b\" {}\n";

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

/// `json` after a teammate's in-place update: serial up by one, an attribute changed, the same
/// resource instances.
fn teammate_update(json: &str) -> String {
    let mut v: serde_json::Value = serde_json::from_str(json).unwrap();
    v["serial"] = (v["serial"].as_u64().unwrap() + 1).into();
    v["resources"][0]["instances"][0]["attributes"]["input"] =
        serde_json::json!({ "value": "changed by a teammate", "type": "string" });
    serde_json::to_string_pretty(&v).unwrap()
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
        p.write("tf.tfstate", &tfstate());
        p.ok(&["sync", "tf.tfstate"]);
        p.write("main.tf", TWO);
        let t = p.fails(&["apply", "-auto-approve"]);
        assert!(t.contains("oxid apply -take-over"), "{t}");
        p.ok(&["state", "export", "-out=x.tfstate"]);
        p.stdout(&["state", "export"]);
        // Still a mirror: written by sync only.
        let t = p.fails(&["apply", "-auto-approve"]);
        assert!(t.contains("oxid apply -take-over"), "{t}");
        p.ok(&["sync", "tf.tfstate"]);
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
        // Nothing written since the import: exported as before.
        p.ok(&["state", "export", "-out=first.tfstate"]);
        // A teammate applies with Terraform.
        let theirs = teammate_write(&imported);
        p.write("terraform.tfstate", &theirs);
        let t = p.fails(&["state", "export"]);
        let serial = serde_json::from_str::<serde_json::Value>(&imported).unwrap()["serial"]
            .as_u64()
            .unwrap();
        assert!(
            t.contains("was written after oxid last read it")
                && t.contains(&format!("serial is {} now, above the {serial}", serial + 1))
                && t.contains("-force"),
            "{t}"
        );
        let t = p.fails(&["apply", "-auto-approve", "-take-over"]);
        assert!(t.contains("was written after oxid last read it"), "{t}");
        // Their state is untouched; -force goes ahead.
        assert_eq!(
            std::fs::read_to_string(p.join("terraform.tfstate")).unwrap(),
            theirs
        );
        let ours = p.stdout(&["state", "export", "-force"]);
        // Pushed: the file holds oxid's own export, so neither the next export nor a take-over
        // overwrites anything of Terraform's, also once oxid changed more.
        p.write("terraform.tfstate", &ours);
        p.ok(&["apply", "-auto-approve", "-take-over"]);
        p.write("main.tf", TWO);
        p.ok(&["apply", "-auto-approve"]);
        let ours = p.stdout(&["state", "export"]);
        // As `tofu state push` leaves it: two above the export's serial.
        let mut pushed: serde_json::Value = serde_json::from_str(&ours).unwrap();
        pushed["serial"] = (pushed["serial"].as_u64().unwrap() + 2).into();
        p.write("terraform.tfstate", &pushed.to_string());
        p.write("main.tf", ONE);
        p.ok(&["apply", "-auto-approve"]);
        // Pushed, then a teammate applies: refused again.
        let ours = p.stdout(&["state", "export"]);
        p.write("terraform.tfstate", &ours);
        p.stdout(&["state", "export"]);
        p.write("terraform.tfstate", &teammate_write(&ours));
        let t = p.fails(&["state", "export"]);
        assert!(t.contains("was written after oxid last read it"), "{t}");
        let t = p.fails(&["apply", "-auto-approve", "-take-over"]);
        assert!(t.contains("was written after oxid last read it"), "{t}");
        // Another lineage there is refused as well.
        let other = ours.replace(
            serde_json::from_str::<serde_json::Value>(&ours).unwrap()["lineage"]
                .as_str()
                .unwrap(),
            "00000000-0000-0000-0000-000000000000",
        );
        p.write("terraform.tfstate", &other);
        let t = p.fails(&["state", "export"]);
        assert!(t.contains("its lineage is 00000000-"), "{t}");
    }
}

/// An export that was never pushed, then a teammate's in-place update (the same instances):
/// the export's serial is far above the state's, so the update is not taken for that export.
#[test]
fn unpushed_export_then_teammate_update_is_refused() {
    for db in dbs() {
        let p = Project::new(&db, ONE);
        let imported = tfstate();
        p.write("terraform.tfstate", &imported);
        p.ok(&["init"]);
        let ours = p.stdout(&["state", "export"]);
        let serial = |json: &str| {
            serde_json::from_str::<serde_json::Value>(json).unwrap()["serial"]
                .as_u64()
                .unwrap()
        };
        assert_eq!(serial(&ours), serial(&imported) + 1000, "{ours}");
        // Not pushed: tofu still holds the imported state, and a teammate updates in place.
        for _ in 0..3 {
            let now = std::fs::read_to_string(p.join("terraform.tfstate")).unwrap();
            p.write("terraform.tfstate", &teammate_update(&now));
            let t = p.fails(&["state", "export"]);
            assert!(t.contains("was written after oxid last read it"), "{t}");
            let t = p.fails(&["apply", "-auto-approve", "-take-over"]);
            assert!(t.contains("was written after oxid last read it"), "{t}");
        }
    }
}
