//! `plan -json`, `apply -json` and `destroy -json` (OpenTofu's streaming JSON UI), and provider
//! installation from local directories (`init -plugin-dir`, `filesystem_mirror`,
//! `dev_overrides`). Only the built-in provider and fake provider packages: no network.

use std::path::Path;
use std::process::{Command, Output, Stdio};

fn oxid(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        // No CLI configuration or plugin directories of the machine running the tests.
        .env("HOME", dir)
        // Windows keeps the CLI configuration and plugins under %APPDATA%.
        .env("APPDATA", dir.join("AppData"))
        .env("TF_CLI_CONFIG_FILE", dir.join("none.tfrc"))
        .env_remove("XDG_DATA_HOME")
        .env_remove("XDG_CONFIG_HOME")
        .env_remove("OXID_DATABASE_URL")
        .stdin(Stdio::null());
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd.output().unwrap()
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

#[track_caller]
fn ok(o: Output) -> String {
    let t = text(&o);
    assert!(o.status.success(), "command failed ({}):\n{t}", o.status);
    t
}

/// Every stdout line as a JSON message (anything else on stdout fails).
#[track_caller]
fn messages(o: &Output) -> Vec<serde_json::Value> {
    String::from_utf8_lossy(&o.stdout)
        .lines()
        .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("not JSON ({e}): {l}")))
        .collect()
}

fn of_type<'a>(msgs: &'a [serde_json::Value], t: &str) -> Vec<&'a serde_json::Value> {
    msgs.iter().filter(|m| m["type"] == t).collect()
}

fn texts(msgs: &[serde_json::Value], t: &str) -> Vec<String> {
    let mut out: Vec<String> = of_type(msgs, t)
        .iter()
        .map(|m| m["@message"].as_str().unwrap().to_string())
        .collect();
    out.sort();
    out
}

const DATA: &str = r#"
resource "terraform_data" "a" {
  input = "one"
}
resource "terraform_data" "b" {
  input = terraform_data.a.output
}
output "out" {
  value = terraform_data.a.output
}
"#;

#[test]
fn test_json_ui_streams_opentofu_messages() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(d.join("main.tf"), DATA).unwrap();
    ok(oxid(d, &["init"], &[]));

    let o = oxid(d, &["plan", "-json"], &[]);
    assert!(o.status.success(), "{}", text(&o));
    let msgs = messages(&o);
    assert_eq!(msgs[0]["type"], "version");
    assert_eq!(msgs[0]["ui"], "1.2");
    for m in &msgs {
        for key in ["@level", "@message", "@module", "@timestamp", "type"] {
            assert!(m.get(key).is_some(), "{key} missing: {m}");
        }
    }
    assert_eq!(
        texts(&msgs, "planned_change"),
        [
            "terraform_data.a: Plan to create",
            "terraform_data.b: Plan to create"
        ]
    );
    let change = &of_type(&msgs, "planned_change")[0]["change"];
    assert_eq!(change["action"], "create");
    assert_eq!(change["resource"]["implied_provider"], "terraform");
    assert_eq!(change["resource"]["resource_key"], serde_json::Value::Null);
    let summary = of_type(&msgs, "change_summary")[0];
    assert_eq!(
        summary["@message"],
        "Plan: 2 to add, 0 to change, 0 to destroy."
    );
    assert_eq!(summary["changes"]["operation"], "plan");
    assert_eq!(
        of_type(&msgs, "outputs")[0]["outputs"]["out"]["action"],
        "create"
    );

    // `--json` is still the plan document.
    let o = oxid(d, &["plan", "--json"], &[]);
    let doc: serde_json::Value = serde_json::from_slice(&o.stdout).expect("one JSON document");
    assert!(doc.get("resource_changes").is_some(), "{doc}");

    // Apply needs -auto-approve: the JSON UI cannot ask.
    let o = oxid(d, &["apply", "-json"], &[]);
    assert!(!o.status.success());
    let msgs = messages(&o);
    let diag = of_type(&msgs, "diagnostic");
    assert_eq!(
        diag[0]["diagnostic"]["summary"],
        "Plan file or auto-approve required"
    );

    let o = oxid(d, &["apply", "-json", "-auto-approve"], &[]);
    assert!(o.status.success(), "{}", text(&o));
    let msgs = messages(&o);
    assert_eq!(
        texts(&msgs, "apply_start"),
        [
            "terraform_data.a: Creating...",
            "terraform_data.b: Creating..."
        ]
    );
    let done = of_type(&msgs, "apply_complete");
    assert_eq!(done.len(), 2);
    assert_eq!(done[0]["hook"]["id_key"], "id");
    // Any duration: a slow runner takes a second or more.
    let msg = done[0]["@message"].as_str().unwrap();
    assert!(
        regex::Regex::new(r"Creation complete after \d+s \[id=")
            .unwrap()
            .is_match(msg),
        "{msg}"
    );
    let summary = of_type(&msgs, "change_summary");
    assert_eq!(
        summary.last().unwrap()["@message"],
        "Apply complete! Resources: 2 added, 0 changed, 0 destroyed."
    );
    let outputs = of_type(&msgs, "outputs");
    let out = &outputs.last().unwrap()["outputs"]["out"];
    assert_eq!(
        (&out["type"], &out["value"]),
        (&"string".into(), &"one".into())
    );

    // An update and a forget (`removed`, destroy = false).
    std::fs::write(
        d.join("main.tf"),
        r#"
resource "terraform_data" "a" {
  input = "two"
}
removed {
  from = terraform_data.b
  lifecycle {
    destroy = false
  }
}
output "out" {
  value = terraform_data.a.output
}
"#,
    )
    .unwrap();
    let o = oxid(d, &["apply", "-json", "-auto-approve"], &[]);
    assert!(o.status.success(), "{}", text(&o));
    let msgs = messages(&o);
    assert_eq!(
        texts(&msgs, "planned_change"),
        [
            "terraform_data.a: Plan to update",
            "terraform_data.b: Plan to remove"
        ]
    );
    assert_eq!(
        texts(&msgs, "refresh_start").len(),
        1,
        "terraform_data.a is refreshed"
    );
    let start = texts(&msgs, "apply_start");
    assert_eq!(start.len(), 1);
    assert!(
        start[0].starts_with("terraform_data.a: Modifying... [id="),
        "{start:?}"
    );
    let warn = of_type(&msgs, "diagnostic");
    assert_eq!(warn[0]["@level"], "warn");
    assert_eq!(
        warn[0]["diagnostic"]["summary"],
        "Resource going to be removed from the state"
    );
    let summary = of_type(&msgs, "change_summary");
    assert_eq!(
        summary.last().unwrap()["@message"],
        "Apply complete! Resources: 0 added, 1 changed, 0 destroyed, 1 forgotten."
    );

    let o = oxid(d, &["destroy", "-json", "-auto-approve"], &[]);
    assert!(o.status.success(), "{}", text(&o));
    let msgs = messages(&o);
    assert_eq!(
        texts(&msgs, "planned_change"),
        ["terraform_data.a: Plan to delete"]
    );
    let start = texts(&msgs, "apply_start");
    assert!(
        start[0].starts_with("terraform_data.a: Destroying... [id="),
        "{start:?}"
    );
    // The elapsed seconds depend on the runner.
    let done = texts(&msgs, "apply_complete");
    assert!(
        done.len() == 1
            && done[0].starts_with("terraform_data.a: Destruction complete after ")
            && done[0].ends_with('s'),
        "{done:?}"
    );
    assert_eq!(
        of_type(&msgs, "change_summary").last().unwrap()["@message"],
        "Destroy complete! Resources: 1 destroyed."
    );
}

/// An error before anything runs is one error diagnostic, and the exit status is 1.
#[test]
fn test_json_ui_reports_errors_as_diagnostics() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(
        d.join("main.tf"),
        "resource \"terraform_data\" \"a\" {\n  input = var.nope\n}\n",
    )
    .unwrap();
    ok(oxid(d, &["init"], &[]));
    let o = oxid(d, &["plan", "-json"], &[]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o));
    let msgs = messages(&o);
    let diag = of_type(&msgs, "diagnostic");
    assert_eq!(diag.len(), 1, "{msgs:?}");
    assert_eq!(diag[0]["@level"], "error");
    assert_eq!(diag[0]["diagnostic"]["severity"], "error");
}

// ─── Provider installation ───────────────────────────────────────────────────

const FAKE: &str = r#"
terraform {
  required_providers {
    fake  = { source = "example.com/acme/fake" }
    other = { source = "example.com/acme/other", version = "~> 1.0" }
  }
}
"#;

fn platform() -> String {
    let (os, arch) = oxid::provider::registry::detect_platform();
    format!("{os}_{arch}")
}

/// A mirror with `example.com/acme/fake` 1.0.0 unpacked and `example.com/acme/other` 1.2.0
/// packed (and an older 1.1.0).
fn mirror(root: &Path) {
    let p = platform();
    let fake = root.join(format!("example.com/acme/fake/1.0.0/{p}"));
    std::fs::create_dir_all(&fake).unwrap();
    std::fs::write(fake.join("terraform-provider-fake_v1.0.0"), "#!/bin/sh\n").unwrap();
    std::fs::write(fake.join("LICENSE"), "MIT").unwrap();
    let other = root.join("example.com/acme/other");
    std::fs::create_dir_all(&other).unwrap();
    for v in ["1.1.0", "1.2.0"] {
        let file =
            std::fs::File::create(other.join(format!("terraform-provider-other_{v}_{p}.zip")))
                .unwrap();
        let mut zip = zip::ZipWriter::new(file);
        zip.start_file(
            format!("terraform-provider-other_v{v}"),
            zip::write::SimpleFileOptions::default(),
        )
        .unwrap();
        std::io::Write::write_all(&mut zip, v.as_bytes()).unwrap();
        zip.finish().unwrap();
    }
}

fn lock(dir: &Path) -> oxid::provider::lockfile::LockFile {
    oxid::provider::lockfile::LockFile::load(&dir.join(".terraform.lock.hcl")).unwrap()
}

#[test]
fn test_init_plugin_dir_installs_and_locks_local_packages() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(d.join("main.tf"), FAKE).unwrap();
    let m = d.join("mirror");
    mirror(&m);
    let plugin_dir = format!("-plugin-dir={}", m.display());

    let out = ok(oxid(d, &["init", &plugin_dir], &[]));
    assert!(out.contains("Incomplete lock file information"), "{out}");
    let l = lock(d);
    let fake = &l.providers["example.com/acme/fake"];
    assert_eq!(fake.version, "1.0.0");
    let unpacked = m.join(format!("example.com/acme/fake/1.0.0/{}", platform()));
    assert_eq!(
        fake.hashes,
        [oxid::provider::registry::package_h1(&unpacked).unwrap()]
    );
    let other = &l.providers["example.com/acme/other"];
    assert_eq!(other.version, "1.2.0", "newest matching version");
    let zip = std::fs::read(m.join(format!(
        "example.com/acme/other/terraform-provider-other_1.2.0_{}.zip",
        platform()
    )))
    .unwrap();
    assert_eq!(
        other.hashes,
        [oxid::provider::registry::h1_hash(&zip).unwrap()]
    );
    assert!(d
        .join(".oxid/providers/example.com/acme/fake/1.0.0/terraform-provider-fake_v1.0.0")
        .exists());

    // Again: from the cache, checked against the lock file.
    let out = ok(oxid(d, &["init", &plugin_dir], &[]));
    assert!(out.contains("Using cached provider"), "{out}");

    // A package that changed since it was locked is refused.
    std::fs::remove_dir_all(d.join(".oxid/providers")).unwrap();
    std::fs::write(unpacked.join("LICENSE"), "changed").unwrap();
    let o = oxid(d, &["init", &plugin_dir], &[]);
    assert!(!o.status.success());
    assert!(
        text(&o).contains("doesn't match any of the checksums"),
        "{}",
        text(&o)
    );

    // Only these directories: a provider they lack is not looked up anywhere else.
    let o = oxid(
        d,
        &[
            "init",
            &format!("-plugin-dir={}", d.join("empty").display()),
        ],
        &[],
    );
    assert!(!o.status.success());
    assert!(text(&o).contains("cannot search"), "{}", text(&o));
}

#[test]
fn test_cli_config_filesystem_mirror_and_dev_overrides() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(d.join("main.tf"), FAKE).unwrap();
    let m = d.join("mirror");
    mirror(&m);
    // `/` in HCL strings (a `\\` starts an escape there), on Windows too.
    let fwd = |p: &Path| p.display().to_string().replace('\\', "/");
    let config = d.join("cli.tfrc");
    std::fs::write(
        &config,
        format!(
            "provider_installation {{\n  filesystem_mirror {{\n    path    = \"{}\"\n    include = [\"example.com/acme/fake\"]\n  }}\n  direct {{\n    exclude = [\"example.com/*/*\"]\n  }}\n}}\n",
            fwd(&m)
        ),
    )
    .unwrap();
    let env = [("TF_CLI_CONFIG_FILE", config.to_str().unwrap())];
    // `other` is in the mirror, but the mirror only serves `fake`, and direct excludes it.
    let o = oxid(d, &["init"], &env);
    assert!(!o.status.success());
    let out = text(&o);
    assert!(
        out.contains(
            "provider example.com/acme/other was not found in any of the search locations"
        ),
        "{out}"
    );
    assert_eq!(lock(d).providers["example.com/acme/fake"].version, "1.0.0");

    // A dev_overrides provider is never installed or locked, and every command warns.
    let dev = d.join("dev");
    std::fs::create_dir_all(&dev).unwrap();
    std::fs::write(dev.join("terraform-provider-other"), "#!/bin/sh\n").unwrap();
    std::fs::write(
        &config,
        format!(
            "provider_installation {{\n  dev_overrides {{\n    \"example.com/acme/other\" = \"{}\"\n  }}\n  filesystem_mirror {{\n    path = \"{}\"\n  }}\n}}\n",
            fwd(&dev),
            fwd(&m)
        ),
    )
    .unwrap();
    let out = ok(oxid(d, &["init"], &env));
    assert!(
        out.contains("Provider development overrides are in effect"),
        "{out}"
    );
    assert!(
        out.contains("Skip oxid init when using provider development overrides"),
        "{out}"
    );
    assert!(!lock(d).providers.contains_key("example.com/acme/other"));
    assert!(!dev.join(".oxid-verified").exists());
    let out = ok(oxid(d, &["validate"], &env));
    assert!(
        out.replace('\\', "/")
            .contains(&format!(" - example.com/acme/other in {}", fwd(&dev))),
        "{out}"
    );

    // dev_overrides must come first.
    std::fs::write(
        &config,
        "provider_installation {\n  direct {}\n  dev_overrides {\n    \"a/b\" = \"/x\"\n  }\n}\n",
    )
    .unwrap();
    let o = oxid(d, &["validate"], &env);
    assert!(
        o.status.success(),
        "a CLI configuration problem is reported, not fatal"
    );
    assert!(
        text(&o).contains("must appear before all other installation methods"),
        "{}",
        text(&o)
    );
}

/// A saved plan applied with `-json` reports only its changes before applying them, as
/// OpenTofu does.
#[test]
fn test_json_ui_saved_plan_reports_only_changes() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(d.join("main.tf"), DATA).unwrap();
    ok(oxid(d, &["init"], &[]));
    ok(oxid(d, &["plan", "-out=tfplan"], &[]));
    let o = oxid(d, &["apply", "-json", "tfplan"], &[]);
    assert!(o.status.success(), "{}", text(&o));
    let msgs = messages(&o);
    let kinds: Vec<&str> = msgs.iter().map(|m| m["type"].as_str().unwrap()).collect();
    let before_apply = &kinds[..kinds.iter().position(|k| *k == "apply_start").unwrap()];
    assert_eq!(
        before_apply,
        ["version", "planned_change", "planned_change"]
    );
    assert_eq!(texts(&msgs, "change_summary").len(), 1);
}

#[test]
fn test_cli_config_problems_are_not_fatal_and_network_mirror_is_used() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(d.join("main.tf"), FAKE).unwrap();
    let config = d.join("cli.tfrc");
    std::fs::write(
        &config,
        "provider_installation {\n  dev_overrides {\n    \"a/b/c/d\" = \"/x\"\n  }\n  network_mirror {\n    url = \"https://mirror.example.com/\"\n  }\n}\n",
    )
    .unwrap();
    let env = [("TF_CLI_CONFIG_FILE", config.to_str().unwrap())];
    let out = ok(oxid(d, &["validate"], &env));
    assert!(out.contains("not a valid provider source string"), "{out}");
    let o = oxid(d, &["init"], &env);
    assert!(!o.status.success());
    // The mirror is asked (and is unreachable here), not refused.
    assert!(text(&o).contains("mirror.example.com"), "{}", text(&o));
    assert!(!text(&o).contains("does not support yet"), "{}", text(&o));
}

/// The project's own `terraform.d/plugins` is used only when named: a cloned repository
/// could ship an unsigned provider there (OpenTofu searches it implicitly).
#[test]
fn test_project_plugin_dir_needs_opting_in() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(d.join("main.tf"), FAKE).unwrap();
    let project = d.join("terraform.d/plugins");
    mirror(&project);
    // Not used (with a registry that is never asked for these, so no network).
    let direct_only = d.join("direct.tfrc");
    std::fs::write(
        &direct_only,
        "provider_installation {\n  direct {\n    exclude = [\"example.com/*/*\"]\n  }\n}\n",
    )
    .unwrap();
    let o = oxid(
        d,
        &["init"],
        &[("TF_CLI_CONFIG_FILE", direct_only.to_str().unwrap())],
    );
    let out = text(&o);
    assert!(!o.status.success(), "{out}");
    assert_eq!(
        out.matches("terraform.d/plugins is ignored").count(),
        1,
        "{out}"
    );
    assert!(out.contains("-plugin-dir=terraform.d/plugins"), "{out}");
    assert!(!d.join(".oxid/providers/example.com").exists(), "{out}");
    // Without a provider_installation block: the user-level directory (HOME is the test
    // directory; on Windows %APPDATA%) is searched, the project's is not.
    let user = match cfg!(windows) {
        true => "AppData/terraform.d",
        false => ".terraform.d",
    };
    let fake = d.join(format!(
        "{user}/plugins/example.com/acme/fake/2.0.0/{}",
        platform()
    ));
    std::fs::create_dir_all(&fake).unwrap();
    std::fs::write(fake.join("terraform-provider-fake_v2.0.0"), "#!/bin/sh\n").unwrap();
    let only_fake = "terraform {\n  required_providers {\n    fake = { source = \"example.com/acme/fake\" }\n  }\n}\n";
    std::fs::write(d.join("main.tf"), only_fake).unwrap();
    let out = ok(oxid(d, &["init"], &[]));
    assert_eq!(
        out.matches("terraform.d/plugins is ignored").count(),
        1,
        "{out}"
    );
    assert_eq!(
        lock(d).providers["example.com/acme/fake"].version,
        "2.0.0",
        "{out}"
    );
    std::fs::remove_dir_all(d.join(user)).unwrap();
    std::fs::remove_dir_all(d.join(".oxid/providers")).unwrap();
    std::fs::remove_file(d.join(".terraform.lock.hcl")).unwrap();
    std::fs::write(d.join("main.tf"), FAKE).unwrap();

    // Named: installed from it, with no warning.
    let out = ok(oxid(d, &["init", "-plugin-dir=terraform.d/plugins"], &[]));
    assert!(!out.contains("is ignored"), "{out}");
    assert_eq!(lock(d).providers["example.com/acme/fake"].version, "1.0.0");
    // Or named by a filesystem_mirror.
    std::fs::remove_file(d.join(".terraform.lock.hcl")).unwrap();
    let config = d.join("cli.tfrc");
    std::fs::write(
        &config,
        "provider_installation {\n  filesystem_mirror {\n    path = \"terraform.d/plugins\"\n  }\n}\n",
    )
    .unwrap();
    let env = [("TF_CLI_CONFIG_FILE", config.to_str().unwrap())];
    let out = ok(oxid(d, &["init"], &env));
    assert!(!out.contains("is ignored"), "{out}");
}
