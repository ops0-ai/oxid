//! The OpenTofu CLI conventions CI pipelines rely on: flag spellings, exit statuses, global
//! `-chdir`, `TF_CLI_ARGS*`, `TF_INPUT` and `TF_WORKSPACE`, and the output formats of
//! `state list`, `validate -json` and `state pull`. Only the built-in `terraform_data`
//! resource: no provider download.

use std::path::Path;
use std::process::{Command, Output, Stdio};

fn oxid_env(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(dir)
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .env_remove("OXID_WORKSPACE")
        .env_remove("TF_WORKSPACE")
        .env_remove("TF_CLI_ARGS")
        .env_remove("TF_CLI_ARGS_plan")
        .env_remove("TF_INPUT")
        .stdin(Stdio::null());
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd.output().unwrap()
}

fn oxid(dir: &Path, args: &[&str]) -> Output {
    oxid_env(dir, args, &[])
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

fn stdout(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).to_string()
}

#[track_caller]
fn ok(o: Output) -> Output {
    assert!(o.status.success(), "command failed:\n{}", text(&o));
    o
}

/// Exit status 1 (not clap's 2: "changes present" under -detailed-exitcode), with `needle`.
#[track_caller]
fn usage_error(o: Output, needle: &str) {
    let t = text(&o);
    assert_eq!(o.status.code(), Some(1), "{t}");
    assert!(t.contains(needle), "expected {needle:?} in:\n{t}");
}

const CONFIG: &str = r#"
variable "x" {
  default = "1"
}
resource "terraform_data" "a" {
  input = var.x
}
output "o" {
  value = terraform_data.a.output
}
"#;

/// A directory holding the project in `sub/` (for `-chdir=sub`), initialized.
fn project() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("sub")).unwrap();
    std::fs::write(dir.path().join("sub/main.tf"), CONFIG).unwrap();
    ok(oxid(dir.path(), &["-chdir=sub", "init"]));
    dir
}

#[test]
fn usage_errors_exit_1_and_unknown_flags_are_refused() {
    let dir = project();
    let d = &dir.path().join("sub");
    usage_error(
        oxid(d, &["plan", "-foo"]),
        "flag provided but not defined: -foo",
    );
    // Not `-c hdir=x` (the configuration directory): -chdir goes before the command.
    usage_error(oxid(d, &["plan", "-chdir=x"]), "--chdir");
    usage_error(oxid(d, &["plan", "--target"]), "a value is required");
    usage_error(oxid(d, &["plan", "-refresh=maybe"]), "invalid value");
    usage_error(oxid(d, &["nosuchcommand"]), "unrecognized subcommand");
    usage_error(oxid(d, &["import", "terraform_data.a"]), "<ID>");
    // OpenTofu 1.11.5's words for `-json` on a command without it, not an internal flag name.
    let o = oxid(d, &["state", "show", "-json", "terraform_data.a"]);
    usage_error(o, "flag provided but not defined: -json");
    assert!(!text(&oxid(d, &["state", "show", "-json", "x"])).contains("ui-json"));
    usage_error(
        oxid_env(d, &["version"], &[("TF_CLI_ARGS", "-foo")]),
        "flag provided but not defined: -foo",
    );
    // Help and version still exit 0.
    for args in [&["-version"][..], &["--version"], &["version"], &["-help"]] {
        let o = ok(oxid(d, args));
        assert!(text(&o).contains("oxid"), "{args:?}");
    }
    // As tofu: all three print the same.
    let version = stdout(&ok(oxid(d, &["version"])));
    assert_eq!(stdout(&ok(oxid(d, &["-version"]))), version);
    assert_eq!(stdout(&ok(oxid(d, &["--version"]))), version);
    let chdir_version = stdout(&ok(oxid(dir.path(), &["-chdir=sub", "-version"])));
    assert_eq!(chdir_version, version);
    let o = oxid(dir.path(), &["-chdir=nope", "plan"]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o));
    assert!(text(&o).contains("Error handling -chdir option"));
}

#[test]
fn tofu_flags_are_accepted() {
    let dir = project();
    let d = dir.path();
    let init = ok(oxid(
        d,
        &[
            "-chdir=sub",
            "init",
            "-input=false",
            "-reconfigure",
            "-migrate-state",
            "-force-copy",
            "-get=false",
            "-backend=false",
            "-backend-config=bucket=x",
            "-no-color",
        ],
    ));
    assert!(
        text(&init).contains("-backend-config is ignored: oxid keeps state in .oxid/oxid.db"),
        "{}",
        text(&init)
    );
    for refresh in ["-refresh", "-refresh=true", "-refresh=false"] {
        let o = oxid(
            d,
            &[
                "-chdir=sub",
                "plan",
                refresh,
                "-lock=false",
                "-lock",
                "-lock-timeout=1s",
                "-compact-warnings",
                "-concise",
                "-no-color",
                "-input=false",
                "-detailed-exitcode=true",
                "-destroy=false",
            ],
        );
        assert_eq!(o.status.code(), Some(2), "{refresh}: {}", text(&o));
    }
    ok(oxid(
        d,
        &[
            "-chdir=sub",
            "apply",
            "-auto-approve=true",
            "-refresh=false",
        ],
    ));
    // As `tofu state list`: one address per line, nothing else on stdout.
    let o = ok(oxid(d, &["-chdir=sub", "state", "list"]));
    assert_eq!(stdout(&o), "terraform_data.a\n");
    let list = |a: &str| stdout(&ok(oxid(d, &["-chdir=sub", "state", "list", a])));
    assert_eq!(list("terraform_data.a"), "terraform_data.a\n");
    assert_eq!(list("terraform_data.b"), "");
    assert_eq!(list("module.a"), "");
    // `state pull`: the Terraform state file on stdout.
    let o = ok(oxid(d, &["-chdir=sub", "state", "pull"]));
    let state: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(state["version"], 4);
    assert_eq!(state["outputs"]["o"]["value"], "1");
    // `import ADDRESS ID`: oxid's `import resource` (refused here: no such resource block).
    let o = oxid(d, &["-chdir=sub", "import", "terraform_data.b", "id"]);
    assert!(
        text(&o).contains("terraform_data.b is not in the configuration"),
        "{}",
        text(&o)
    );
}

/// `TF_CLI_ARGS` and `TF_CLI_ARGS_<command>` are inserted after the command (shell words),
/// before the command line's own; `TF_INPUT=0` is `-input=false`.
#[test]
fn tf_cli_args_and_tf_input() {
    let dir = project();
    let d = &dir.path().join("sub");
    let o = ok(oxid_env(
        d,
        &["plan"],
        &[
            ("TF_CLI_ARGS", "'-var=x=a b'"),
            ("TF_CLI_ARGS_plan", "-refresh=false -var=x=ignored"),
        ],
    ));
    assert!(stdout(&o).contains("\"a b\""), "{}", text(&o));
    // The command line comes last, so it wins.
    let o = ok(oxid_env(
        d,
        &["plan", "-var=x=cli"],
        &[("TF_CLI_ARGS", "-var=x=env")],
    ));
    assert!(stdout(&o).contains("\"cli\""), "{}", text(&o));
    let o = ok(oxid_env(
        d,
        &["state", "list"],
        &[("TF_CLI_ARGS_state_list", "-filter=terraform_data")],
    ));
    assert_eq!(stdout(&o), "");
    let o = oxid_env(d, &["apply"], &[("TF_INPUT", "0")]);
    assert!(!o.status.success());
    assert!(text(&o).contains("-input=false"), "{}", text(&o));
}

#[test]
fn validate_json_in_tofu_format() {
    let dir = project();
    let d = &dir.path().join("sub");
    let o = ok(oxid(d, &["validate", "-json"]));
    let v: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(
        v,
        serde_json::json!({"format_version": "1.0", "valid": true, "error_count": 0,
            "warning_count": 0, "diagnostics": []})
    );
    std::fs::write(d.join("bad.tf"), "output \"b\" { value = var.nope }\n").unwrap();
    let o = oxid(d, &["validate", "-json"]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o));
    let v: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(v["valid"], false);
    assert_eq!(v["error_count"], 1);
    assert_eq!(v["diagnostics"][0]["severity"], "error");
    assert!(v["diagnostics"][0]["summary"]
        .as_str()
        .unwrap()
        .contains("var.nope"));
}

#[test]
fn workspace_show_select_or_create_and_tf_workspace() {
    let dir = project();
    let d = &dir.path().join("sub");
    assert_eq!(stdout(&ok(oxid(d, &["workspace", "show"]))), "default\n");
    ok(oxid(d, &["workspace", "select", "-or-create", "dev"]));
    assert_eq!(stdout(&ok(oxid(d, &["workspace", "show"]))), "dev\n");
    ok(oxid(d, &["workspace", "select", "-or-create=true", "dev"]));
    assert!(!oxid(d, &["workspace", "select", "nope"]).status.success());

    // As `tofu init`: TF_WORKSPACE naming a missing workspace creates it.
    let env = [("TF_WORKSPACE", "ci")];
    let o = oxid_env(d, &["plan"], &env);
    assert!(
        text(&o).contains("TF_WORKSPACE=ci oxid init"),
        "{}",
        text(&o)
    );
    ok(oxid_env(d, &["init"], &env));
    assert_eq!(
        stdout(&ok(oxid_env(d, &["workspace", "show"], &env))),
        "ci\n"
    );
    ok(oxid_env(d, &["plan"], &env));

    // Not when the workspace has Terraform state oxid would not import (planning to create
    // what exists).
    std::fs::create_dir_all(d.join("terraform.tfstate.d/staging")).unwrap();
    let o = oxid_env(d, &["init"], &[("TF_WORKSPACE", "staging")]);
    assert!(!o.status.success());
    assert!(text(&o).contains("oxid import tfstate"), "{}", text(&o));
}

/// `-backend-config` is ignored with a notice, but refused for the first import from a backend
/// block, whose state oxid would read without those settings.
#[test]
fn backend_config_with_a_backend_block_is_refused_before_the_import() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let config = format!("terraform {{\n  backend \"local\" {{}}\n}}\n{CONFIG}");
    std::fs::write(d.join("main.tf"), config).unwrap();
    let o = oxid(d, &["init", "-backend-config=path=other.tfstate"]);
    assert!(!o.status.success());
    assert!(
        text(&o).contains("tofu state pull > env.tfstate"),
        "{}",
        text(&o)
    );
}

/// A whole destroy leaves no root outputs in state, as OpenTofu.
#[test]
fn destroy_removes_root_outputs() {
    let dir = project();
    let d = &dir.path().join("sub");
    ok(oxid(d, &["apply", "-auto-approve"]));
    let outputs = |d: &Path| stdout(&ok(oxid(d, &["output", "-json"])));
    assert!(outputs(d).contains("\"o\""));
    ok(oxid(d, &["destroy", "-auto-approve"]));
    let o = ok(oxid(d, &["state", "pull"]));
    let state: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(state["outputs"], serde_json::json!({}), "{state}");
    assert!(!outputs(d).contains("\"o\""));
}

/// An s3 backend that assumes a role (`role_arn`, or OpenTofu 1.6+'s `assume_role` block) is
/// refused before any AWS call (the `assume_role = {}` argument and the block form): oxid would read the bucket with the caller's own credentials,
/// maybe another account's state.
#[test]
fn s3_backend_role_assumption_is_refused_not_ignored() {
    for role in [
        "role_arn = \"arn:aws:iam::123456789012:role/state\"",
        "assume_role {\n      role_arn = \"arn:aws:iam::123456789012:role/state\"\n    }",
        // The form OpenTofu 1.11.5 accepts.
        "assume_role = {\n      role_arn = \"arn:aws:iam::123456789012:role/state\"\n    }",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let config = format!(
            "terraform {{\n  backend \"s3\" {{\n    bucket = \"b\"\n    key    = \"k\"\n    \
             region = \"eu-west-1\"\n    {role}\n  }}\n}}\n"
        );
        std::fs::write(dir.path().join("main.tf"), config).unwrap();
        let o = oxid_env(
            dir.path(),
            &["init"],
            &[("AWS_ACCESS_KEY_ID", "x"), ("AWS_SECRET_ACCESS_KEY", "x")],
        );
        let t = text(&o);
        assert!(!o.status.success(), "{t}");
        assert!(
            t.contains("assumes the role arn:aws:iam::123456789012:role/state"),
            "{t}"
        );
        assert!(t.contains("oxid import tfstate"), "{t}");
    }
}

/// A directory without configuration says so, naming `.tf` files (OpenTofu: "No
/// configuration files"), not only the YAML form.
#[test]
fn empty_directory_says_it_has_no_configuration_files() {
    let dir = tempfile::tempdir().unwrap();
    let o = oxid(dir.path(), &["plan"]);
    assert_eq!(o.status.code(), Some(1), "{}", text(&o));
    let t = text(&o);
    assert!(t.contains("No configuration files in ."), "{t}");
    assert!(t.contains(".tf"), "{t}");
}

/// Output changes are padded to every output's name, a null or unchanged one's too, as
/// OpenTofu 1.11.5 pads them: `+ a                         = 2`.
#[test]
fn output_changes_pad_to_every_output_name() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let write = |src: &str| std::fs::write(d.join("main.tf"), src).unwrap();
    write("output \"a\" { value = 2 }\noutput \"a_much_longer_output_name\" { value = null }\n");
    ok(oxid(d, &["init"]));
    let plan = stdout(&ok(oxid(d, &["plan"])));
    assert!(
        plan.contains("\n  + a                         = 2\n"),
        "{plan}"
    );
    write("output \"c_very_long_name_unchanged\" { value = 1 }\n");
    ok(oxid(d, &["apply", "-auto-approve"]));
    write("output \"c_very_long_name_unchanged\" { value = 1 }\noutput \"a\" { value = 2 }\n");
    let plan = stdout(&ok(oxid(d, &["plan"])));
    assert!(
        plan.contains("\n  + a                          = 2\n"),
        "{plan}"
    );
}
