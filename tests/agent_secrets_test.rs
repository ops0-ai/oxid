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

/// A multi-line secret with quotes and backslashes, as a PEM key or a JSON blob is.
const PEM: &str = "-----BEGIN KEY-----\nMIIBOgIBAAJBAKj34GkxFhD90vcNLYLInFEX6Ppy1tPf9Cnzj4p4WGeKLs1Pt8Qu\nq\"uo\\te\\d\n-----END KEY-----\n";

/// Terraform state whose output `pw` is sensitive and holds `secret`.
fn producer(secret: &str) -> String {
    serde_json::json!({
        "version": 4, "terraform_version": "1.11.5", "serial": 1,
        "lineage": "5e5e5e5e-0000-4000-8000-00000000005f",
        "outputs": { "pw": { "value": secret, "type": "string", "sensitive": true } },
        "resources": []
    })
    .to_string()
}

const REMOTE: &str = "data \"terraform_remote_state\" \"p\" {\n  backend = \"local\"\n  config  = { path = \"producer.tfstate\" }\n}\n";

/// [`refused`] for a secret other than [`SECRET`].
#[track_caller]
fn refused_without(r: &Root, args: &[&str], secret: &str) {
    let o = r.run(args, &AGENT);
    let t = harness::text(&o);
    assert!(!o.status.success(), "{args:?} succeeded");
    assert!(
        t.contains("a human must read this sensitive output"),
        "{args:?}"
    );
    assert!(
        !t.contains(secret.lines().nth(1).unwrap_or(secret)),
        "{args:?} printed it"
    );
}

/// A remote state's sensitive output copied into a resource and an unmarked output, in a
/// workspace not encrypted: `show -json` of the saved plan and of the state, and every
/// `output` form that shows the copy, are refused in agent mode. Nothing marks the copies:
/// the plan and the apply's run record where they are (no values), compared in memory, so a
/// multi-line secret with quotes and backslashes is found too (an apply of a saved plan too).
#[test]
fn a_remote_state_secret_copied_into_state_is_refused() {
    let cases = dbs().into_iter().flat_map(|pg| {
        [
            (pg, false, SECRET),
            (pg, true, SECRET),
            (pg, false, PEM),
            (pg, true, PEM),
        ]
    });
    for (pg, saved, secret) in cases {
        let base = tempfile::tempdir().unwrap();
        let tf = format!("{REMOTE}resource \"terraform_data\" \"use\" {{\n  input = data.terraform_remote_state.p.outputs.pw\n}}\noutput \"copy\" {{\n  value = data.terraform_remote_state.p.outputs.pw\n}}\noutput \"plain\" {{\n  value = \"shown\"\n}}\n");
        let r = Root::new(base.path(), "app", &tf, pg);
        r.write("producer.tfstate", &producer(secret));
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
        let line = secret.lines().nth(1).unwrap_or(secret);
        assert!(r.stdout(&["show", "-json", "p.tfplan"]).contains(line));
        assert!(r.stdout(&["show", "-json"]).contains(line));
        for args in [
            &["show", "-json", "p.tfplan"][..],
            &["show", "-json"],
            &["plan", "--json"],
            &["output", "copy"],
            &["output", "-json"],
            &["output"],
        ] {
            refused_without(&r, args, secret);
        }
        let t = harness::ok(r.run(&["output", "plain"], &AGENT));
        assert!(t.contains("shown"), "{t}");
        // The runs hold places, never the value.
        let rows = r.query("SELECT provenance_json FROM runs");
        assert!(
            rows.iter().any(|p| p.contains("remote_secret_paths")),
            "{rows:?}"
        );
        assert!(!rows.iter().any(|p| p.contains(line)), "{rows:?}");
    }
}

/// Once a whole apply no longer reads the remote state, its record supersedes the older one:
/// an equal value the configuration now writes itself (a port, 5432) is not refused. Before,
/// every value equal to a secret any run had read was.
#[test]
fn a_value_no_longer_from_a_remote_state_is_not_refused() {
    let base = tempfile::tempdir().unwrap();
    let tf = format!("{REMOTE}resource \"terraform_data\" \"use\" {{\n  input = data.terraform_remote_state.p.outputs.pw\n}}\n");
    let r = Root::new(base.path(), "app", &tf, false);
    r.write("producer.tfstate", &producer("5432"));
    r.ok(&["init"]);
    r.ok(&["apply", "-auto-approve"]);
    refused_without(&r, &["show", "-json"], "\"5432\"");
    r.write("main.tf", "resource \"terraform_data\" \"use\" {\n  input = \"5432\"\n}\noutput \"port\" {\n  value = 5432\n}\n");
    r.ok(&["apply", "-auto-approve"]);
    let t = harness::ok(r.run(&["show", "-json"], &AGENT));
    assert!(t.contains("5432"), "{t}");
    let t = harness::ok(r.run(&["output", "port"], &AGENT));
    assert!(t.contains("5432"), "{t}");
}

/// An encrypted workspace seals a remote state's multi-line secret with quotes and
/// backslashes wherever it is stored, applied directly or from a saved plan. Before, the saved
/// plan listed only the secrets its JSON body held unescaped, so its apply stored this one in
/// plain text.
#[test]
fn an_encrypted_workspace_seals_a_multi_line_remote_secret() {
    for (pg, saved) in dbs().into_iter().flat_map(|pg| [(pg, false), (pg, true)]) {
        let base = tempfile::tempdir().unwrap();
        let tf = format!("{REMOTE}resource \"terraform_data\" \"use\" {{\n  input = data.terraform_remote_state.p.outputs.pw\n}}\n");
        let mut r = Root::new(base.path(), "app", &tf, pg);
        r.set("OXID_STATE_PASSPHRASE", "a-long-enough-test-passphrase");
        r.write("producer.tfstate", &producer(PEM));
        r.ok(&["init"]);
        r.ok(&["state", "encryption", "enable", "-auto-approve"]);
        match saved {
            true => {
                r.ok(&["plan", "-out=p.tfplan"]);
                r.ok(&["apply", "p.tfplan"])
            }
            false => r.ok(&["apply", "-auto-approve"]),
        };
        let line = PEM.lines().nth(1).unwrap();
        for table in ["resources", "resource_history"] {
            let rows = r.query(&format!("SELECT attributes_json FROM {table}"));
            assert!(!rows.is_empty(), "{table}");
            assert!(!rows.iter().any(|a| a.contains(line)), "{table}: {rows:?}");
        }
        if !pg {
            let bytes = std::fs::read(r.state.join("oxid.db")).unwrap();
            let plain = bytes.windows(line.len()).any(|w| w == line.as_bytes());
            assert!(!plain, "a plain copy in oxid.db");
        }
    }
}

/// `oxid state mv` carries the recorded places to the new address, and `state rm` drops them:
/// a row moved keeps being refused, and a new object at a removed address, written without
/// the secret, is not. Before, the place stayed at the old address, so `show -json` printed
/// the moved row's secret, and refused the new one.
#[test]
fn state_mv_and_rm_carry_the_recorded_places() {
    for pg in dbs() {
        let base = tempfile::tempdir().unwrap();
        let tf = format!("{REMOTE}resource \"terraform_data\" \"a\" {{\n  input = data.terraform_remote_state.p.outputs.pw\n}}\n");
        let r = Root::new(base.path(), "app", &tf, pg);
        r.write("producer.tfstate", &producer(SECRET));
        r.ok(&["init"]);
        r.ok(&["apply", "-auto-approve"]);
        r.ok(&["state", "mv", "terraform_data.a", "terraform_data.b"]);
        refused(&r, &["show", "-json"]);
        r.ok(&["state", "rm", "terraform_data.b"]);
        r.write(
            "main.tf",
            "resource \"terraform_data\" \"b\" {\n  input = \"plain\"\n}\n",
        );
        r.ok(&["apply", "-auto-approve"]);
        let t = harness::ok(r.run(&["show", "-json"], &AGENT));
        assert!(t.contains("plain"), "{t}");
    }
}

/// An apply whose plan read no remote state (`-refresh=false`), with the resource that copies
/// the secret failing ("still unknown during apply") while another is created, keeps the
/// recorded places. Before, it recorded none, and `show -json` printed the secret.
#[test]
fn an_apply_that_read_no_remote_state_keeps_the_places() {
    for pg in dbs() {
        let base = tempfile::tempdir().unwrap();
        let tf = format!("{REMOTE}resource \"terraform_data\" \"use\" {{\n  input = data.terraform_remote_state.p.outputs.pw\n}}\n");
        let r = Root::new(base.path(), "app", &tf, pg);
        r.write("producer.tfstate", &producer(SECRET));
        r.ok(&["init"]);
        r.ok(&["apply", "-auto-approve"]);
        r.write(
            "main.tf",
            &format!("{tf}resource \"terraform_data\" \"other\" {{}}\n"),
        );
        let t = r.fails(&["apply", "-auto-approve", "-refresh=false"]);
        assert!(t.contains("still unknown during apply"), "{t}");
        assert!(r
            .addresses("default")
            .contains(&"terraform_data.other".to_string()));
        refused(&r, &["show", "-json"]);
    }
}
