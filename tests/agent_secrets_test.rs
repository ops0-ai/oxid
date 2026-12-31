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
    assert!(t.contains("a human must read this"), "{args:?}:\n{t}");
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

/// Over a directory (or a device, `-out=/dev/null`), no move to a backup is suggested.
#[test]
fn export_over_a_directory_suggests_no_backup() {
    let base = tempfile::tempdir().unwrap();
    let r = Root::new(base.path(), "app", &harness::config(&["a"]), false);
    r.ok(&["init"]);
    r.ok(&["apply", "-auto-approve"]);
    std::fs::create_dir(r.dir.join("out")).unwrap();
    let t = r.fails(&["state", "export", "-out", "out"]);
    assert!(
        t.contains("is not a file") && !t.contains("pre-oxid"),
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

/// Every form agent mode refuses for a workspace reading a remote state with a sensitive
/// output (design 0009, 9.1).
const FORMS: &[&[&str]] = &[
    &["show", "-json"],
    &["show", "-json", "p.tfplan"],
    &["plan", "--json"],
    &["plan", "--json", "-refresh=false"],
    &["output", "plain"],
    &["output", "-raw", "plain"],
    &["output", "-json"],
    &["output", "-json", "plain"],
    &["output"],
];

/// A configuration reading `producer.tfstate`, copying its `pw` into a resource, with an
/// output not marked sensitive (`plain`).
fn reader_config(extra: &str) -> String {
    format!("{REMOTE}resource \"terraform_data\" \"use\" {{\n  input = data.terraform_remote_state.p.outputs.pw\n}}\noutput \"plain\" {{\n  value = \"shown\"\n}}\n{extra}")
}

/// Each of [`FORMS`] is refused in agent mode for this rule, printing neither `secret` nor
/// the plain output; `plan` and a human's `show -json` still work.
#[track_caller]
fn every_form_refused(r: &Root, secret: &str) {
    forms_refused(r, secret, FORMS);
}

/// [`every_form_refused`] for `forms`.
#[track_caller]
fn forms_refused(r: &Root, secret: &str, forms: &[&[&str]]) {
    if !r.dir.join("p.tfplan").exists() {
        r.ok(&["plan", "-out=p.tfplan"]);
    }
    for args in forms {
        let o = r.run(args, &AGENT);
        let t = harness::text(&o);
        assert!(!o.status.success(), "{args:?} succeeded");
        assert!(
            t.contains("another state through `terraform_remote_state`"),
            "{args:?}: {}",
            t.replace(secret, "<secret>")
        );
        assert!(
            !t.contains(secret) && !t.contains("\"shown\""),
            "{args:?} printed a value"
        );
    }
    harness::ok(r.run(&["plan"], &AGENT));
    assert!(r.stdout(&["show", "-json"]).contains("format_version"));
}

/// A root reading a remote state with a sensitive output, applied: every form is refused.
#[test]
fn a_remote_sensitive_output_refuses_every_form_after_apply() {
    for pg in dbs() {
        let base = tempfile::tempdir().unwrap();
        let r = Root::new(base.path(), "app", &reader_config(""), pg);
        r.write("producer.tfstate", &producer(SECRET));
        r.ok(&["init"]);
        r.ok(&["apply", "-auto-approve"]);
        every_form_refused(&r, SECRET);
        // Also after an apply of a saved plan, and one with refresh off.
        r.ok(&["apply", "p.tfplan"]);
        every_form_refused(&r, SECRET);
        // Refresh off: the remote state is still read (#199), as OpenTofu does.
        r.ok(&["apply", "-auto-approve", "-refresh=false"]);
        every_form_refused(&r, SECRET);
    }
}

/// The same after an apply that failed (a provisioner), and after one killed (`kill -9`)
/// once its run had started: a run that read it, whatever its status, counts.
#[test]
fn a_remote_sensitive_output_refuses_after_a_failed_or_killed_apply() {
    for kill in [false, true] {
        let base = tempfile::tempdir().unwrap();
        let failing = "resource \"terraform_data\" \"f\" {\n  provisioner \"local-exec\" {\n    command = \"exit 1\"\n  }\n}\n";
        let r = Root::new(base.path(), "app", &reader_config(failing), false);
        r.write("producer.tfstate", &producer(SECRET));
        r.ok(&["init"]);
        match kill {
            false => drop(r.fails(&["apply", "-auto-approve"])),
            true => {
                let env = [("OXID_TEST_FAULT", "kill-at:apply:begun")];
                assert!(!r.run(&["apply", "-auto-approve"], &env).status.success());
            }
        }
        // The failed apply stored no output: the forms that would print one.
        let no_outputs: Vec<&[&str]> = (FORMS.iter().copied())
            .filter(|f| f[0] != "output")
            .collect();
        forms_refused(&r, SECRET, &no_outputs);
    }
}

/// The same after the remote secret was rotated, with the secret a map key, and after a
/// released 0.11.2 runner's `state mv` (`OXID_PREV_BIN`, which records nothing of it).
#[test]
fn a_remote_sensitive_output_refuses_after_rotation_a_map_key_and_an_old_runner() {
    let base = tempfile::tempdir().unwrap();
    let r = Root::new(base.path(), "app", &reader_config(""), false);
    r.write("producer.tfstate", &producer(SECRET));
    r.ok(&["init"]);
    r.ok(&["apply", "-auto-approve"]);
    r.write("producer.tfstate", &producer("rotated-canary"));
    r.ok(&["apply", "-auto-approve"]);
    every_form_refused(&r, "rotated-canary");
    // A map whose key is the secret.
    let keyed = serde_json::json!({
        "version": 4, "terraform_version": "1.11.5", "serial": 2,
        "lineage": "5e5e5e5e-0000-4000-8000-00000000005f",
        "outputs": { "pw": { "value": { SECRET: "v" }, "type": ["map", "string"], "sensitive": true } },
        "resources": []
    });
    r.write("producer.tfstate", &keyed.to_string());
    std::fs::remove_file(r.dir.join("p.tfplan")).unwrap();
    r.ok(&["apply", "-auto-approve"]);
    every_form_refused(&r, SECRET);
    let Some(o) = old(
        &r,
        &["state", "mv", "terraform_data.use", "terraform_data.moved"],
    ) else {
        return;
    };
    assert!(o.status.success(), "{}", harness::text(&o));
    std::fs::remove_file(r.dir.join("p.tfplan")).unwrap();
    every_form_refused(&r, SECRET);
}

/// A remote state with no sensitive output is not refused once a 0.11.3 run has read it; a
/// root reading no remote state is never refused by this rule, even with no run recorded.
#[test]
fn no_sensitive_remote_output_or_no_remote_state_is_not_refused() {
    for pg in dbs() {
        let base = tempfile::tempdir().unwrap();
        let plain = serde_json::json!({
            "version": 4, "terraform_version": "1.11.5", "serial": 1,
            "lineage": "5e5e5e5e-0000-4000-8000-00000000005f",
            "outputs": { "pw": { "value": "not-secret", "type": "string" } },
            "resources": []
        });
        let r = Root::new(base.path(), "app", &reader_config(""), pg);
        r.write("producer.tfstate", &plain.to_string());
        r.ok(&["init"]);
        // Never read by 0.11.3: unknown, refused.
        refused_by_rule(&r, &["show", "-json"]);
        r.ok(&["apply", "-auto-approve"]);
        r.ok(&["plan", "-out=p.tfplan"]);
        for args in FORMS {
            let t = harness::ok(r.run(args, &AGENT));
            assert!(
                !t.contains("terraform_remote_state` that has"),
                "{args:?}: {t}"
            );
        }
        // No terraform_remote_state: no run read one, nothing refused.
        let base = tempfile::tempdir().unwrap();
        let tf = "resource \"terraform_data\" \"use\" {\n  input = \"x\"\n}\noutput \"plain\" {\n  value = \"shown\"\n}\n";
        let r = Root::new(base.path(), "app", tf, pg);
        r.ok(&["init"]);
        r.ok(&["apply", "-auto-approve"]);
        r.ok(&["plan", "-out=p.tfplan"]);
        for args in FORMS {
            harness::ok(r.run(args, &AGENT));
        }
    }
}

/// A plan made with `-refresh=false` reads the `terraform_remote_state` (#199), and the apply
/// of its plan file keeps what the plan recorded. Before, the apply rebuilt the plan's
/// options with refresh on, recorded that nothing sensitive was read, and an imported copy of
/// a secret was printed to the agent.
#[test]
fn a_refresh_off_plan_file_does_not_record_false() {
    let base = tempfile::tempdir().unwrap();
    let tf = "data \"terraform_remote_state\" \"r\" {\n  backend = \"local\"\n  config = { path = \"${path.module}/producer.tfstate\" }\n}\nresource \"terraform_data\" \"t\" { input = data.terraform_remote_state.r.outputs.pw }\noutput \"leak\" { value = terraform_data.t.output }\nresource \"terraform_data\" \"x\" { input = \"x\" }\n";
    let r = Root::new(base.path(), "app", tf, false);
    r.write("producer.tfstate", &producer(SECRET));
    let attrs = format!(
        "{{\"id\": \"11111111-2222-3333-4444-555555555555\", \"input\": {{\"value\": \"{SECRET}\", \"type\": \"string\"}}, \"output\": {{\"value\": \"{SECRET}\", \"type\": \"string\"}}, \"triggers_replace\": null}}"
    );
    r.write(
        "src.tfstate",
        &format!(
            "{{\"version\": 4, \"terraform_version\": \"1.9.0\", \"serial\": 3, \"lineage\": \"bbbbbbbb-1111-2222-3333-444444444444\", \"outputs\": {{\"leak\": {{\"value\": \"{SECRET}\", \"type\": \"string\"}}}}, \"resources\": [{{\"mode\": \"managed\", \"type\": \"terraform_data\", \"name\": \"t\", \"provider\": \"provider[\\\"terraform.io/builtin/terraform\\\"]\", \"instances\": [{{\"schema_version\": 0, \"attributes\": {attrs}, \"sensitive_attributes\": []}}]}}]}}"
        ),
    );
    r.ok(&["init", "-backend=false"]);
    r.ok(&["import", "tfstate", "src.tfstate"]);
    r.ok(&["plan", "-refresh=false", "-out=p.tfplan"]);
    r.ok(&["apply", "p.tfplan"]);
    refused_by_rule(&r, &["output", "-raw", "leak"]);
    refused_by_rule(&r, &["show", "-json"]);
}

#[track_caller]
fn refused_by_rule(r: &Root, args: &[&str]) {
    let o = r.run(args, &AGENT);
    let t = harness::text(&o);
    assert!(!o.status.success(), "{args:?} succeeded");
    assert!(
        t.contains("another state through `terraform_remote_state`"),
        "{t}"
    );
}

/// Nothing derived from a remote state's secret is kept by the rule: no run row and no plan
/// file field but the plan itself holds the secret, its JSON-escaped form or its SHA-256.
#[test]
fn nothing_secret_derived_is_recorded() {
    use sha2::Digest;
    let base = tempfile::tempdir().unwrap();
    let r = Root::new(base.path(), "app", &reader_config(""), false);
    r.write("producer.tfstate", &producer(PEM));
    r.ok(&["init"]);
    r.ok(&["apply", "-auto-approve"]);
    r.ok(&["plan", "-out=p.tfplan"]);
    let escaped = serde_json::to_string(PEM).unwrap();
    let forms = [
        PEM.to_string(),
        escaped[1..escaped.len() - 1].to_string(),
        hex::encode(sha2::Sha256::digest(PEM.as_bytes())),
    ];
    let runs = r.query("SELECT provenance_json FROM runs").join("\n");
    assert!(runs.contains("\"read_remote_sensitive\":true"), "{runs}");
    let file: serde_json::Value = serde_json::from_str(&r.read("p.tfplan")).unwrap();
    let mut body: serde_json::Value = serde_json::from_str(file["body"].as_str().unwrap()).unwrap();
    body.as_object_mut().unwrap().remove("plan");
    assert_eq!(body["read_remote_sensitive"], true);
    let body = body.to_string();
    let db = std::fs::read(r.state.join("oxid.db")).unwrap();
    for f in &forms {
        assert!(
            !runs.contains(f.as_str()) && !body.contains(f.as_str()),
            "{f}"
        );
    }
    let hash = forms[2].as_bytes();
    assert!(
        !db.windows(hash.len()).any(|w| w == hash),
        "a digest in oxid.db"
    );
}

/// `args` run by the released 0.11.2 binary (`OXID_PREV_BIN`) on `r`'s state; `None`, said,
/// without it or for another version (0.11.3 records the remote read, so it is no old writer).
fn old(r: &Root, args: &[&str]) -> Option<std::process::Output> {
    let Ok(prev) = std::env::var("OXID_PREV_BIN") else {
        eprintln!("skipped: OXID_PREV_BIN unset (the released 0.11.2 binary)");
        return None;
    };
    let version = std::process::Command::new(&prev)
        .arg("version")
        .output()
        .unwrap();
    if !String::from_utf8_lossy(&version.stdout).starts_with("oxid v0.11.2") {
        eprintln!("skipped: OXID_PREV_BIN is not oxid 0.11.2 (it records nothing of the read)");
        return None;
    }
    let mut cmd = std::process::Command::new(&prev);
    cmd.current_dir(&r.dir)
        .args(["-c", ".", "-w", r.state.to_str().unwrap()])
        .args(args)
        .env("NO_COLOR", "1")
        .env("OXID_AGENT_DETECT", "0")
        .stdin(std::process::Stdio::null());
    for var in common::CI_VARS {
        cmd.env_remove(var);
    }
    cmd.envs(r.env.iter().map(|(k, v)| (k.as_str(), v.as_str())));
    Some(cmd.output().unwrap())
}

/// The rule, in full (design 0009, 9.1): refused when a state-writing run recorded a
/// sensitive read, or one recorded nothing (0.11.2 or older); else, when the configuration
/// declares a `terraform_remote_state`, when this command read a sensitive one or no writer
/// recorded either value yet.
#[test]
fn the_remote_values_rule() {
    use oxid::state::models::{remote_values_refused, RemoteReads};
    let reads = |writer_true, writer_absent, newest: Option<bool>| RemoteReads {
        writer_true,
        writer_absent,
        writer_bool: newest.is_some() || writer_true,
        newest,
    };
    // (writer true, writer absent, newest writer's value, declares, current) -> refused
    let table = [
        ((false, false, None), false, false, false), // nothing written, no remote state
        ((false, false, None), true, false, true),   // remote state, never recorded
        ((false, false, Some(false)), true, false, false), // every writer recorded false
        ((false, false, Some(false)), true, true, true), // this command read a sensitive one
        ((true, false, Some(false)), false, false, true), // sticky, whatever the configuration
        ((false, true, None), false, false, false),  // a 0.11.2 writer, no remote state
        ((false, true, None), true, false, true),    // a 0.11.2 writer newest, a remote state
        ((false, true, Some(false)), true, false, false), // 0.11.2 history, then 0.11.3 false
        ((false, false, None), false, true, false),  // no declaration: current alone lifts
    ];
    for ((t, a, n), declares, current, refused) in table {
        assert_eq!(
            remote_values_refused(reads(t, a, n), declares, current),
            refused,
            "{:?}",
            ((t, a, n), declares, current)
        );
    }
}

/// A `terraform_remote_state` read only at apply (its settings depend on a resource the apply
/// creates, or it `depends_on` a resource replaced every run) counts as a sensitive read, so
/// every form stays refused. Before, the run recorded false and `output` printed the secret.
#[test]
fn a_remote_state_read_only_at_apply_counts() {
    for (name, tf) in [
        (
            "settings",
            "resource \"terraform_data\" \"p\" {\n  input = \"producer.tfstate\"\n}\ndata \"terraform_remote_state\" \"p\" {\n  backend = \"local\"\n  config  = { path = \"${path.module}/${terraform_data.p.output}\" }\n}\nresource \"terraform_data\" \"use\" {\n  input = data.terraform_remote_state.p.outputs.pw\n}\noutput \"plain\" {\n  value = \"shown\"\n}\noutput \"copy\" {\n  value = data.terraform_remote_state.p.outputs.pw\n}\n",
        ),
        (
            "depends_on",
            "resource \"terraform_data\" \"always\" {\n  triggers_replace = timestamp()\n}\ndata \"terraform_remote_state\" \"p\" {\n  backend    = \"local\"\n  config     = { path = \"producer.tfstate\" }\n  depends_on = [terraform_data.always]\n}\nresource \"terraform_data\" \"use\" {\n  input = data.terraform_remote_state.p.outputs.pw\n}\noutput \"plain\" {\n  value = \"shown\"\n}\noutput \"copy\" {\n  value = data.terraform_remote_state.p.outputs.pw\n}\n",
        ),
    ] {
        let base = tempfile::tempdir().unwrap();
        let r = Root::new(base.path(), "app", tf, false);
        r.write("producer.tfstate", &producer(SECRET));
        r.ok(&["init"]);
        r.ok(&["apply", "-auto-approve"]);
        let runs = r.query("SELECT provenance_json FROM runs WHERE operation = 'apply'");
        assert!(
            runs.iter().all(|p| p.contains("\"read_remote_sensitive\":true")),
            "{name}: {runs:?}"
        );
        every_form_refused(&r, SECRET);
    }
}

/// Plan runs never count: an agent's `plan -out -var f=plain.tfstate` (reading a state with
/// no sensitive output) does not lift the refusal. A 0.11.2 apply (no record) refuses, before
/// or after a 0.11.3 apply that recorded false. Before, either lifted it.
#[test]
fn plan_runs_and_old_writers_do_not_lift_it() {
    let plain = serde_json::json!({
        "version": 4, "terraform_version": "1.11.5", "serial": 1,
        "lineage": "5e5e5e5e-0000-4000-8000-00000000006f",
        "outputs": { "pw": { "value": "not-secret", "type": "string" } },
        "resources": []
    })
    .to_string();
    let tf = "variable \"f\" {\n  default = \"producer.tfstate\"\n}\ndata \"terraform_remote_state\" \"p\" {\n  backend = \"local\"\n  config  = { path = \"${path.module}/${var.f}\" }\n}\nresource \"terraform_data\" \"use\" {\n  input = data.terraform_remote_state.p.outputs.pw\n}\noutput \"plain\" {\n  value = \"shown\"\n}\n";
    let base = tempfile::tempdir().unwrap();
    let r = Root::new(base.path(), "app", tf, false);
    r.write("producer.tfstate", &producer(SECRET));
    r.write("plain.tfstate", &plain);
    r.ok(&["init"]);
    r.ok(&["apply", "-auto-approve"]);
    harness::ok(r.run(&["plan", "-out=x.plan", "-var", "f=plain.tfstate"], &AGENT));
    every_form_refused(&r, SECRET);
    // A workspace that only ever read a state with no sensitive output, then an old writer.
    let base = tempfile::tempdir().unwrap();
    let tf_plain = tf.replace("producer.tfstate", "plain.tfstate");
    let r = Root::new(base.path(), "app", &tf_plain, false);
    r.write("plain.tfstate", &plain);
    r.ok(&["init"]);
    r.ok(&["apply", "-auto-approve"]);
    harness::ok(r.run(&["output", "plain"], &AGENT));
    let Some(o) = old(
        &r,
        &["apply", "-auto-approve", "-replace=terraform_data.use"],
    ) else {
        return;
    };
    assert!(o.status.success(), "{}", harness::text(&o));
    refused_by_rule(&r, &["output", "plain"]);
    // A newer 0.11.3 apply that read the remote state and found no sensitive output lifts it.
    r.ok(&["apply", "-auto-approve", "-replace=terraform_data.use"]);
    harness::ok(r.run(&["output", "plain"], &AGENT));
}

/// Another configuration directory (`-c`), one with no `terraform_remote_state`, does not lift
/// the refusal of a workspace a run recorded a sensitive read for.
#[test]
fn another_configuration_does_not_lift_it() {
    let base = tempfile::tempdir().unwrap();
    let r = Root::new(base.path(), "app", &reader_config(""), false);
    r.write("producer.tfstate", &producer(SECRET));
    r.ok(&["init"]);
    r.ok(&["apply", "-auto-approve"]);
    let other = base.path().join("other");
    std::fs::create_dir_all(&other).unwrap();
    std::fs::write(
        other.join("main.tf"),
        "output \"plain\" {\n  value = \"shown\"\n}\n",
    )
    .unwrap();
    let mut env = AGENT.to_vec();
    env.extend(r.env.iter().map(|(k, v)| (k.as_str(), v.as_str())));
    let o = std::process::Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(&r.dir)
        .args([
            "-c",
            other.to_str().unwrap(),
            "-w",
            r.state.to_str().unwrap(),
        ])
        .args(["output", "-json"])
        .env("NO_COLOR", "1")
        .envs(env)
        .output()
        .unwrap();
    let t = harness::text(&o);
    assert!(!o.status.success() && !t.contains(SECRET), "{t}");
    assert!(t.contains("reads, or has read, another state"), "{t}");
}

/// While refused, agent mode's `apply` and `refresh` list every output as <sensitive>, their
/// `-json` forms leave every value out, and `show PLANFILE` (the human form) is refused too.
#[test]
fn apply_and_refresh_mask_every_output() {
    let base = tempfile::tempdir().unwrap();
    let r = Root::new(
        base.path(),
        "app",
        &reader_config(
            "output \"copy\" {\n  value = data.terraform_remote_state.p.outputs.pw\n}\n",
        ),
        false,
    );
    r.write("producer.tfstate", &producer(SECRET));
    r.ok(&["init"]);
    r.ok(&["apply", "-auto-approve"]);
    for args in [
        &["apply", "-auto-approve"][..],
        &["refresh"],
        &["apply", "-auto-approve", "-json"],
        &["refresh", "-json"],
    ] {
        let t = harness::ok(r.run(args, &AGENT));
        assert!(
            !t.contains(SECRET) && !t.contains("\"shown\""),
            "{args:?}: {t}"
        );
    }
    let t = harness::ok(r.run(&["apply", "-auto-approve"], &AGENT));
    assert!(t.contains("plain = <sensitive>"), "{t}");
    r.ok(&["plan", "-out=p.tfplan"]);
    refused_by_rule(&r, &["show", "p.tfplan"]);
    // A human: as before.
    assert!(r
        .ok(&["apply", "-auto-approve"])
        .contains("plain = \"shown\""));
}

/// A plan file made while the rule refused this workspace is refused wherever `show` reads
/// it, also from another directory (its own configuration, no remote state; its own
/// database), when its own plan read no sensitive
/// output (the remote state's outputs are no longer sensitive). Before, it was shown there.
#[test]
fn a_plan_file_is_refused_from_another_directory() {
    let base = tempfile::tempdir().unwrap();
    let r = Root::new(base.path(), "app", &reader_config(""), false);
    r.write("producer.tfstate", &producer(SECRET));
    r.ok(&["init"]);
    r.ok(&["apply", "-auto-approve"]);
    let plain = serde_json::json!({
        "version": 4, "terraform_version": "1.11.5", "serial": 2,
        "lineage": "5e5e5e5e-0000-4000-8000-00000000005f",
        "outputs": { "pw": { "value": SECRET, "type": "string" } },
        "resources": []
    });
    r.write("producer.tfstate", &plain.to_string());
    r.ok(&["plan", "-out=p.tfplan"]);
    let elsewhere = base.path().join("elsewhere");
    std::fs::create_dir_all(&elsewhere).unwrap();
    std::fs::copy(r.dir.join("p.tfplan"), elsewhere.join("p.tfplan")).unwrap();
    std::fs::write(
        elsewhere.join("main.tf"),
        "output \"o\" {\n  value = \"o\"\n}\n",
    )
    .unwrap();
    for json in [true, false] {
        let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_oxid"));
        cmd.current_dir(&elsewhere)
            .args(["-c", ".", "-w", ".oxid", "show"])
            .args(json.then_some("-json"))
            .arg("p.tfplan")
            .env("NO_COLOR", "1")
            .env_remove("OXID_DATABASE_URL")
            .env_remove("OXID_DATABASE_SCHEMA")
            .envs(AGENT);
        let o = cmd.output().unwrap();
        let t = harness::text(&o);
        assert!(
            !o.status.success() && !t.contains(SECRET),
            "json={json}: {t}"
        );
        assert!(
            t.contains("another state through `terraform_remote_state`"),
            "{t}"
        );
    }
}

/// A `terraform_remote_state` with no instances (`count = 0`) reads nothing: once applied,
/// the workspace is not refused. Before, it was refused for good (no writer recorded a flag).
#[test]
fn a_remote_state_with_no_instances_reads_nothing() {
    let base = tempfile::tempdir().unwrap();
    let tf = "data \"terraform_remote_state\" \"r\" {\n  count   = 0\n  backend = \"local\"\n  config  = { path = \"${path.module}/nope.tfstate\" }\n}\nresource \"terraform_data\" \"a\" {\n  input = \"a\"\n}\noutput \"x\" {\n  value = \"x\"\n}\n";
    let r = Root::new(base.path(), "app", tf, false);
    r.ok(&["init"]);
    r.ok(&["apply", "-auto-approve"]);
    let t = harness::ok(r.run(&["output", "x"], &AGENT));
    assert!(t.contains('x'), "{t}");
    harness::ok(r.run(&["show", "-json"], &AGENT));
}
