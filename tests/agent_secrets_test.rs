//! Agent mode and secret output (design 0009, 9.1): every form that prints a sensitive value in
//! plain text (`output NAME`, `-raw`, `-json NAME`, `output -json`, `show -json`, `show -json
//! PLANFILE`, `plan --json`) is refused with `sensitive_output` under `OXID_AGENT_ID`, printing
//! no value; a human gets them as before; and the export's refusal over an existing file names
//! the two moves.

mod common;
#[path = "backend_import/harness.rs"]
mod harness;
#[path = "common/project.rs"]
mod project;
#[path = "common/roots.rs"]
mod roots;

use roots::*;

const SECRET: &str = "hunter2-canary";
const AGENT: [(&str, &str); 1] = [("OXID_AGENT_ID", "bot-1")];

fn secret_config() -> String {
    format!(
        "variable \"pw\" {{\n  default   = \"{SECRET}\"\n  sensitive = true\n}}\nresource \"terraform_data\" \"a\" {{\n  input = var.pw\n}}\noutput \"pw\" {{\n  value     = var.pw\n  sensitive = true\n}}\noutput \"plain\" {{\n  value = \"shown\"\n}}\n"
    )
}

#[track_caller]
fn refused(r: &Root, args: &[&str]) {
    let o = r.run(args, &AGENT);
    let t = harness::text(&o);
    assert!(!o.status.success(), "{args:?} succeeded:\n{t}");
    assert!(
        t.contains("a human must read this sensitive output"),
        "{args:?}:\n{t}"
    );
    assert!(!t.contains(SECRET), "{args:?} printed the secret:\n{t}");
}

#[test]
fn agent_mode_refuses_every_form_of_secret_output() {
    for pg in dbs() {
        let base = tempfile::tempdir().unwrap();
        let mut r = Root::new(base.path(), "app", &secret_config(), pg);
        r.set("OXID_STATE_PASSPHRASE", "a-long-enough-test-passphrase");
        r.ok(&["init"]);
        r.ok(&["apply", "-auto-approve"]);
        r.ok(&["plan", "-out=p.tfplan"]);
        for args in [
            &["output", "pw"][..],
            &["output", "-raw", "pw"],
            &["output", "-json", "pw"],
            &["output", "-json"],
            &["show", "-json"],
            &["show", "-json", "p.tfplan"],
            &["plan", "--json"],
        ] {
            refused(&r, args);
        }
        // The code agents read.
        let o = r.run(&["plan", "--json"], &AGENT);
        let t = String::from_utf8_lossy(&o.stdout);
        assert!(t.contains("\"sensitive_output\""), "{t}");
        // Without a secret in the form: allowed; `output` alone masks.
        let t = harness::ok(r.run(&["output"], &AGENT));
        assert!(
            t.contains("pw = <sensitive>") && t.contains("plain = \"shown\""),
            "{t}"
        );
        harness::ok(r.run(&["output", "plain"], &AGENT));
        harness::ok(r.run(&["plan"], &AGENT));
        // A human: as before.
        assert!(r.ok(&["output", "-raw", "pw"]).contains(SECRET));
        assert!(r.stdout(&["show", "-json"]).contains(SECRET));
        r.stdout(&["plan", "--json"]);
    }
}

/// A plan whose only secret is a data source's sensitive attribute (a remote state's sensitive
/// output) is refused for `plan --json` and `show -json PLANFILE`. The plan document does not
/// mark it, so it is found as one of the run's secrets, which an encrypted workspace's saved
/// plan lists.
#[test]
fn a_sensitive_data_source_alone_refuses_plan_json() {
    let base = tempfile::tempdir().unwrap();
    let producer = format!(
        r#"{{"version":4,"terraform_version":"1.11.5","serial":1,"lineage":"5e5e5e5e-0000-4000-8000-00000000005e","outputs":{{"pw":{{"value":"{SECRET}","type":"string","sensitive":true}}}},"resources":[]}}"#
    );
    let tf = "data \"terraform_remote_state\" \"p\" {\n  backend = \"local\"\n  config  = { path = \"producer.tfstate\" }\n}\nresource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\n";
    let mut r = Root::new(base.path(), "app", tf, false);
    r.set("OXID_STATE_PASSPHRASE", "a-long-enough-test-passphrase");
    r.write("producer.tfstate", &producer);
    r.ok(&["init"]);
    r.ok(&["plan", "-out=p.tfplan"]);
    refused(&r, &["plan", "--json"]);
    refused(&r, &["show", "-json", "p.tfplan"]);
}

#[test]
fn export_over_an_existing_file_names_the_two_moves() {
    let base = tempfile::tempdir().unwrap();
    let r = Root::new(base.path(), "app", &harness::config(&["a"]), false);
    r.ok(&["init"]);
    r.ok(&["apply", "-auto-approve"]);
    r.write("terraform.tfstate", "{}");
    let t = r.fails(&["state", "export", "-out", "terraform.tfstate"]);
    assert!(
        t.contains("`oxid state export -out=oxid.tfstate`")
            && t.contains(
                "`mv terraform.tfstate terraform.tfstate.pre-oxid && mv oxid.tfstate terraform.tfstate`"
            ),
        "{t}"
    );
}

/// A refresh-only plan whose only secret is in `resource_drift` (a sensitive file deleted
/// outside oxid: the refreshed state no longer holds it) is refused for `plan --json`.
#[test]
fn a_secret_only_in_resource_drift_refuses_plan_json() {
    let base = tempfile::tempdir().unwrap();
    let tf = format!(
        "resource \"local_sensitive_file\" \"f\" {{\n  filename = \"${{path.module}}/f.txt\"\n  content  = \"{SECRET}\"\n}}\n"
    );
    let r = Root::new(base.path(), "app", &tf, false);
    r.ok(&["init"]);
    r.ok(&["apply", "-auto-approve"]);
    std::fs::remove_file(r.dir.join("f.txt")).unwrap();
    // As a human sees it: the secret is in the drift, and not in the refreshed prior state.
    let doc: serde_json::Value =
        serde_json::from_str(&r.stdout(&["plan", "-refresh-only", "--json"])).unwrap();
    let drift = doc["resource_drift"].as_array().expect("resource_drift");
    assert!(
        drift
            .iter()
            .any(|d| d["address"] == "local_sensitive_file.f"),
        "{doc}"
    );
    assert!(
        !doc["prior_state"]
            .to_string()
            .contains("local_sensitive_file"),
        "{doc}"
    );
    refused(&r, &["plan", "-refresh-only", "--json"]);
}

/// An output not marked sensitive whose value copies a marked attribute's value (or a
/// sensitive output's) is refused in agent mode in every form that prints it.
#[test]
fn an_unmarked_output_that_copies_a_secret_is_refused() {
    let base = tempfile::tempdir().unwrap();
    let tf = format!(
        "variable \"pw\" {{\n  default   = \"{SECRET}\"\n  sensitive = true\n}}\nresource \"terraform_data\" \"x\" {{\n  input = var.pw\n}}\noutput \"leak2\" {{\n  value = {{ a = terraform_data.x.output }}\n}}\noutput \"fine\" {{\n  value = \"shown\"\n}}\n"
    );
    let r = Root::new(base.path(), "app", &tf, false);
    r.ok(&["init"]);
    r.ok(&["apply", "-auto-approve"]);
    assert!(
        r.ok(&["output", "-json", "leak2"]).contains(SECRET),
        "the human sees it"
    );
    for args in [
        &["output", "-json", "leak2"][..],
        &["output", "leak2"],
        &["output", "-json"],
        &["output"],
    ] {
        refused(&r, args);
    }
    let t = harness::ok(r.run(&["output", "fine"], &AGENT));
    assert!(t.contains("shown"), "{t}");
}

/// A remote state's sensitive output copied into a resource and an unmarked output, in a
/// workspace not encrypted: `show -json` of the saved plan and of the state, and every
/// `output` form that shows the copy, are refused in agent mode. Nothing marks the copies:
/// the plan file lists its secrets, and the runs record which values they read (an apply of a
/// saved plan too).
#[test]
fn a_remote_state_secret_copied_into_state_is_refused() {
    for (pg, saved) in dbs().into_iter().flat_map(|pg| [(pg, false), (pg, true)]) {
        let base = tempfile::tempdir().unwrap();
        let producer = format!(
            r#"{{"version":4,"terraform_version":"1.11.5","serial":1,"lineage":"5e5e5e5e-0000-4000-8000-00000000005f","outputs":{{"pw":{{"value":"{SECRET}","type":"string","sensitive":true}}}},"resources":[]}}"#
        );
        let tf = "data \"terraform_remote_state\" \"p\" {\n  backend = \"local\"\n  config  = { path = \"producer.tfstate\" }\n}\nresource \"terraform_data\" \"use\" {\n  input = data.terraform_remote_state.p.outputs.pw\n}\noutput \"copy\" {\n  value = data.terraform_remote_state.p.outputs.pw\n}\noutput \"plain\" {\n  value = \"shown\"\n}\n";
        let r = Root::new(base.path(), "app", tf, pg);
        r.write("producer.tfstate", &producer);
        r.ok(&["init"]);
        match saved {
            true => {
                r.ok(&["plan", "-out=first.tfplan"]);
                r.ok(&["apply", "first.tfplan"])
            }
            false => r.ok(&["apply", "-auto-approve"]),
        };
        r.ok(&["plan", "-out=p.tfplan"]);
        // A human sees it.
        assert!(r.stdout(&["show", "-json", "p.tfplan"]).contains(SECRET));
        assert!(r.stdout(&["show", "-json"]).contains(SECRET));
        for args in [
            &["show", "-json", "p.tfplan"][..],
            &["show", "-json"],
            &["plan", "--json"],
            &["output", "copy"],
            &["output", "-json"],
            &["output"],
        ] {
            refused(&r, args);
        }
        let t = harness::ok(r.run(&["output", "plain"], &AGENT));
        assert!(t.contains("shown"), "{t}");
    }
}
