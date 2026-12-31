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
    // OpenTofu 1.11.5's words for `-json` on a command without it (`graph`; `state show` has
    // it since 0.10), not an internal flag name.
    let o = oxid(d, &["graph", "-json"]);
    usage_error(o, "flag provided but not defined: -json");
    assert!(!text(&oxid(d, &["graph", "-json"])).contains("ui-json"));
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

/// Typos next to the commands 0.11.4 adds (`migration`, `state pending inspect`) get clap's tip,
/// as every visible command's do (`oxid pla` names `plan`); a new command refuses another's
/// flags as any command does.
#[test]
fn hidden_commands_change_no_usage_error() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let stderr = |args: &[&str]| {
        let o = oxid(d, args);
        assert_eq!(o.status.code(), Some(1), "{}", text(&o));
        assert!(o.stdout.is_empty(), "{}", text(&o));
        // clap names the binary as invoked: `oxid.exe` on Windows.
        String::from_utf8_lossy(&o.stderr).replace("oxid.exe", "oxid")
    };
    assert_eq!(
        stderr(&["migrate"]),
        "error: unrecognized subcommand 'migrate'\n\n  tip: a similar subcommand exists: \
         'migration'\n\nUsage: oxid [OPTIONS] <COMMAND>\n\nFor more information, try \
         '--help'.\n"
    );
    assert_eq!(
        stderr(&["state", "pending", "inspec"]),
        "error: unrecognized subcommand 'inspec'\n\n  tip: a similar subcommand exists: \
         'inspect'\n\nUsage: oxid state pending [OPTIONS] <COMMAND>\n\nFor more \
         information, try '--help'.\n"
    );
    // `-cancel` is `migration handback`'s, not `freeze`'s: refused as another visible
    // command's flag is (`oxid plan -lockfile=x`), by clap.
    let t = stderr(&["migration", "freeze", "-cancel"]);
    assert!(
        t.starts_with("error: unexpected argument '--cancel' found"),
        "{t}"
    );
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
    // -backend=false opens no state database (design 0009, 8): plan needs an init without it.
    assert!(
        text(&init).contains("-backend-config is ignored with -backend=false"),
        "{}",
        text(&init)
    );
    ok(oxid(d, &["-chdir=sub", "init", "-input=false"]));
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
    let o = ok(oxid(d, &["workspace", "show"]));
    assert_eq!(stdout(&o), "default\n");
    // Nothing on stderr either (no "Using ... backend" line), as tofu and oxid 0.10.
    assert_eq!(String::from_utf8_lossy(&o.stderr), "");
    // With -json the name goes to stderr (stdout is the document), and nothing else.
    let o = ok(oxid(d, &["workspace", "show", "-json"]));
    assert_eq!(String::from_utf8_lossy(&o.stderr), "default\n");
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

    // A Terraform workspace without a state file: created, and said.
    std::fs::create_dir_all(d.join("terraform.tfstate.d/staging")).unwrap();
    let o = ok(oxid_env(d, &["init"], &[("TF_WORKSPACE", "staging")]));
    assert!(text(&o).contains("No Terraform state at"), "{}", text(&o));
}

/// `-backend-config` is merged into the backend block's settings, as OpenTofu's partial
/// configuration, to read the state (design 0008, 10.3).
#[test]
fn backend_config_is_merged_into_the_backend_block() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let config = format!("terraform {{\n  backend \"local\" {{}}\n}}\n{CONFIG}");
    std::fs::write(d.join("main.tf"), config).unwrap();
    std::fs::write(d.join("other.tfstate"), "").unwrap();
    let o = ok(oxid(d, &["init", "-backend-config=path=other.tfstate"]));
    assert!(
        text(&o).contains("used to read the Terraform state"),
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

/// An s3 backend that assumes a role (`role_arn`, or OpenTofu 1.6+'s `assume_role`) assumes it
/// through STS before reading (never with the caller's own credentials): here an STS endpoint
/// that answers nothing, so the read fails on the role, and nothing is created.
#[test]
fn s3_backend_role_assumption_is_used_not_ignored() {
    for role in [
        "role_arn = \"arn:aws:iam::123456789012:role/state\"",
        "assume_role {\n      role_arn = \"arn:aws:iam::123456789012:role/state\"\n    }",
        // The form OpenTofu 1.11.5 accepts.
        "assume_role = {\n      role_arn = \"arn:aws:iam::123456789012:role/state\"\n    }",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let config = format!(
            "terraform {{\n  backend \"s3\" {{\n    bucket = \"b\"\n    key    = \"k\"\n    \
             region = \"eu-west-1\"\n    endpoints = {{ sts = \"http://127.0.0.1:1\" }}\n    \
             {role}\n  }}\n}}\n"
        );
        std::fs::write(dir.path().join("main.tf"), config).unwrap();
        let o = oxid_env(
            dir.path(),
            &["init"],
            &[
                ("AWS_ACCESS_KEY_ID", "x"),
                ("AWS_SECRET_ACCESS_KEY", "x"),
                ("AWS_MAX_ATTEMPTS", "1"),
                ("AWS_EC2_METADATA_DISABLED", "true"),
            ],
        );
        let t = text(&o);
        assert!(!o.status.success(), "{t}");
        assert!(t.contains("s3://b/k"), "{t}");
        assert!(!dir.path().join(".oxid/oxid.db").exists(), "{t}");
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

/// `-target-file` (relative to `-chdir`, `#` comments, a blank line refused), the plan options
/// OpenTofu refuses together, and the local-backend options, each in OpenTofu's words.
#[test]
fn target_files_and_refused_option_combinations() {
    let dir = project();
    let d = &dir.path().join("sub");
    std::fs::write(d.join("t.txt"), "# why\nterraform_data.a # this one\n").unwrap();
    let o = ok(oxid(
        dir.path(),
        &["-chdir=sub", "plan", "-target-file=t.txt"],
    ));
    assert!(
        text(&o).contains("terraform_data.a will be created"),
        "{}",
        text(&o)
    );
    assert!(text(&o).contains("Resource targeting is in effect"));
    ok(oxid_env(
        d,
        &["plan"],
        &[("TF_CLI_ARGS", "-target-file=t.txt")],
    ));
    std::fs::write(d.join("blank.txt"), "terraform_data.a\n\n").unwrap();
    let o = oxid(d, &["plan", "-target-file=blank.txt"]);
    assert!(text(&o).contains("on blank.txt line 2"), "{}", text(&o));
    usage_error(o, "Variable name required");
    std::fs::write(d.join("space.txt"), "\u{feff}terraform_data.a\n   \n").unwrap();
    let o = oxid(d, &["plan", "-target-file=space.txt"]);
    assert!(text(&o).contains("on space.txt line 2"), "{}", text(&o));
    usage_error(oxid(d, &["plan", "-target-file=nope.txt"]), "open nope.txt");
    // A file naming nothing is refused: it must never become a whole-workspace destroy.
    ok(oxid(d, &["apply", "-auto-approve"]));
    std::fs::write(d.join("empty.txt"), "").unwrap();
    std::fs::write(d.join("comments.txt"), "# only\n# comments\n").unwrap();
    for file in ["empty.txt", "comments.txt"] {
        let flag = format!("-target-file={file}");
        for args in [
            &["plan", "-destroy", flag.as_str()][..],
            &["destroy", "-auto-approve", flag.as_str()],
        ] {
            usage_error(oxid(d, args), &format!("{file} names no address"));
        }
    }
    assert_eq!(
        stdout(&ok(oxid(d, &["state", "list"]))),
        "terraform_data.a\n"
    );
    usage_error(
        oxid(d, &["apply", "-target-file=t.txt", "p.bin"]),
        "-target-file cannot be used with a saved plan",
    );

    let exclusive = "The target and exclude planning options are mutually-exclusive";
    usage_error(oxid(d, &["plan", "-target=a.b", "-exclude=a.b"]), exclusive);
    usage_error(
        oxid(d, &["plan", "-target-file=t.txt", "-exclude=a.b"]),
        exclusive,
    );
    let replace = "Forcing resource instance replacement (with -replace=...) is allowed only in \
                   normal planning mode.";
    usage_error(oxid(d, &["plan", "-destroy", "-replace=a.b"]), replace);
    usage_error(oxid(d, &["plan", "-refresh-only", "-replace=a.b"]), replace);
    usage_error(
        oxid(d, &["destroy", "-auto-approve", "-replace=a.b"]),
        replace,
    );
    usage_error(
        oxid(d, &["plan", "-refresh-only", "-refresh=false"]),
        "It doesn't make sense to use -refresh-only at the same time as -refresh=false",
    );
    usage_error(
        oxid(d, &["plan", "-refresh-only", "-destroy"]),
        "The -destroy and -refresh-only options are mutually-exclusive.",
    );
    // oxid's own `--state` is not OpenTofu's.
    ok(oxid(d, &["blast-radius", "terraform_data.a", "--state"]));
    for flag in ["-state=x", "-state-out=x", "-backup=x", "--state=x"] {
        usage_error(
            oxid(d, &["plan", flag]),
            "oxid keeps state in its database (`-w`, `OXID_DATABASE_URL`)",
        );
    }
}

#[test]
fn init_lockfile_readonly_flags() {
    let dir = project();
    let d = &dir.path().join("sub");
    usage_error(
        oxid(d, &["init", "-upgrade", "-lockfile=readonly"]),
        "The -upgrade flag conflicts with -lockfile=readonly.",
    );
    usage_error(oxid(d, &["init", "-lockfile=bogus"]), "invalid value");
    ok(oxid(d, &["init", "-lockfile=readonly"]));
}

/// Setting a deprecated root variable warns, in OpenTofu's words; leaving it at its default
/// does not.
#[test]
fn deprecated_root_variables_warn_when_set() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let config =
        "variable \"old\" {\n  default    = \"d\"\n  deprecated = \"Use new instead.\"\n}\n\
                  resource \"terraform_data\" \"a\" {\n  input = var.old\n}\n";
    std::fs::write(d.join("main.tf"), config).unwrap();
    ok(oxid(d, &["init"]));
    let summary = "Warning: Deprecated variable used from the root module";
    let detail = "The root variable \"old\" is deprecated with the following message: Use new \
                  instead.";
    let env = [("TF_VAR_old", "y")];
    let cases = [
        (&["plan", "-var", "old=x"][..], &env[..0]),
        (&["plan"], &env[..]),
        (
            &["plan", "-deprecation=module:none", "-var=old=x"],
            &env[..0],
        ),
    ];
    for (args, env) in cases {
        let o = ok(oxid_env(d, args, env));
        assert!(text(&o).contains(summary), "{args:?}: {}", text(&o));
        assert_eq!(text(&o).matches(detail).count(), 1, "{}", text(&o));
    }
    let o = ok(oxid(d, &["plan"]));
    assert!(!text(&o).contains("Deprecated"), "{}", text(&o));
}

/// `watch` relays an unknown Terraform event (its text may hold values) at debug through the
/// target that relays terraform output: shown with TF_LOG_PROVIDER, not with TF_LOG alone.
#[test]
fn watch_keeps_unknown_events_behind_tf_log_provider() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    let canary = "watch-canary-5d1e";
    let event = format!("{{\"type\":\"weird\",\"@message\":\"{canary}\"}}\n");
    let watch = |env: (&str, &str)| {
        let mut child = Command::new(env!("CARGO_BIN_EXE_oxid"))
            .current_dir(dir.path())
            .arg("watch")
            .env_remove("TF_LOG")
            .env_remove("TF_LOG_PROVIDER")
            .env("NO_COLOR", "1")
            .env(env.0, env.1)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        stdin.write_all(event.as_bytes()).unwrap();
        drop(stdin);
        text(&ok(child.wait_with_output().unwrap()))
    };
    assert!(!watch(("TF_LOG", "DEBUG")).contains(canary));
    assert!(watch(("TF_LOG_PROVIDER", "DEBUG")).contains(canary));
}

/// A `terraform_remote_state` that reads the Terraform state a workspace oxid manages was
/// imported from (frozen since) warns once, naming the workspace; another state does not.
#[test]
fn remote_state_of_an_imported_workspace_warns_once() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let state = |lineage: &str| {
        format!(
            r#"{{"version":4,"terraform_version":"1.11.5","serial":3,"lineage":"{lineage}","outputs":{{"v":{{"value":"hi","type":"string"}}}},"resources":[{{"mode":"managed","type":"terraform_data","name":"a","provider":"provider[\"terraform.io/builtin/terraform\"]","instances":[{{"schema_version":0,"attributes":{{"id":"i","input":null,"output":null,"triggers_replace":null}},"sensitive_attributes":[]}}]}}]}}"#
        )
    };
    std::fs::write(d.join("terraform.tfstate"), state("frozen-lineage")).unwrap();
    std::fs::write(d.join("other.tfstate"), state("another-lineage")).unwrap();
    let read = |name: &str, path: &str| {
        format!(
            "data \"terraform_remote_state\" \"{name}\" {{\n  backend = \"local\"\n  config  = \
             {{ path = \"{path}\" }}\n}}\n"
        )
    };
    std::fs::write(
        d.join("main.tf"),
        format!(
            "resource \"terraform_data\" \"a\" {{}}\n{}{}{}output \"v\" {{\n  value = \
             [data.terraform_remote_state.x.outputs.v, data.terraform_remote_state.y.outputs.v, \
             data.terraform_remote_state.z.outputs.v]\n}}\n",
            read("x", "terraform.tfstate"),
            read("y", "terraform.tfstate"),
            read("z", "other.tfstate"),
        ),
    )
    .unwrap();
    ok(oxid(d, &["init"]));
    let t = text(&ok(oxid(d, &["plan"])));
    let needle = "reads the Terraform state that oxid workspace \"default\" was imported from";
    assert_eq!(t.matches(needle).count(), 1, "{t}");
    assert!(
        t.contains("data.terraform_remote_state.x reads")
            || t.contains("data.terraform_remote_state.y reads"),
        "{t}"
    );
    // Only imported so far: not yet "written since".
    assert!(
        t.contains("oxid applies to that workspace from now on"),
        "{t}"
    );
    ok(oxid(d, &["apply", "-auto-approve"]));
    // Written since: the outputs come from oxid's copy, said once (design 0009, 7).
    let t = text(&ok(oxid(d, &["plan"])));
    let note = "outputs read from oxid workspace \"default\"";
    assert_eq!(t.matches(note).count(), 1, "{t}");
    assert!(!t.contains(needle), "{t}");
    // Another state (another lineage) alone: no warning.
    std::fs::write(
        d.join("main.tf"),
        format!(
            "resource \"terraform_data\" \"a\" {{}}\n{}output \"v\" {{\n  value = \
             data.terraform_remote_state.z.outputs.v\n}}\n",
            read("z", "other.tfstate"),
        ),
    )
    .unwrap();
    let t = text(&ok(oxid(d, &["plan"])));
    assert!(!t.contains("was imported from"), "{t}");
}

/// Inside a changed object, `id`, `name` and `tags` are shown even when unchanged, at any
/// depth, as `tofu plan` 1.11.5 shows this update (its text, copied).
#[test]
fn plan_shows_unchanged_id_name_and_tags_inside_objects() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(
        d.join("main.tf"),
        "variable \"name\" {\n  default = \"qa\"\n}\nresource \"terraform_data\" \"o\" {\n  \
         input = { id = \"i\", name = \"n\", tags = [\"a\"], tags_all = { a = \"b\" }, \
         other = [1], x = var.name, m = { tags = \"t\", y = var.name, id = 3 } }\n}\n",
    )
    .unwrap();
    ok(oxid(d, &["init"]));
    ok(oxid(d, &["apply", "-auto-approve"]));
    let plan = stdout(&ok(oxid(d, &["plan", "-var=name=qb"])));
    let tofu = r#"      ~ input  = {
            id       = "i"
          ~ m        = {
                id   = 3
                tags = "t"
              ~ y    = "qa" -> "qb"
            }
            name     = "n"
            tags     = [
                "a",
            ]
          ~ x        = "qa" -> "qb"
            # (2 unchanged attributes hidden)
        }
"#;
    assert!(plan.contains(tofu), "{plan}");
}

/// What each object depends on, as `tofu state pull` (`dependencies`) and `tofu show -json`
/// (`depends_on`) 1.11.5 give it for this configuration: every resource and data source reached
/// through references, locals, module inputs and outputs and `depends_on`, by configuration
/// address, sorted. And `terraform_version` is the OpenTofu language version oxid follows.
#[test]
fn state_pull_and_show_json_give_dependencies() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::create_dir(d.join("mod")).unwrap();
    std::fs::write(
        d.join("other.tfstate"),
        r#"{"version":4,"terraform_version":"1.11.5","serial":1,"lineage":"o","outputs":{"v":{"value":"hi","type":"string"}},"resources":[]}"#,
    )
    .unwrap();
    std::fs::write(
        d.join("main.tf"),
        r#"
resource "terraform_data" "a" { input = "x" }
resource "terraform_data" "b" { input = terraform_data.a.output }
locals { l = terraform_data.b.output }
resource "terraform_data" "c" { input = local.l }
module "m" {
  source = "./mod"
  in     = terraform_data.c.output
}
resource "terraform_data" "d" { input = module.m.out }
resource "terraform_data" "e" { depends_on = [module.m] }
data "terraform_remote_state" "o" {
  backend = "local"
  config  = { path = "other.tfstate" }
}
resource "terraform_data" "f" { input = data.terraform_remote_state.o.outputs.v }
"#,
    )
    .unwrap();
    std::fs::write(
        d.join("mod/main.tf"),
        "variable \"in\" {}\nresource \"terraform_data\" \"x\" { input = var.in }\n\
         resource \"terraform_data\" \"free\" {}\noutput \"out\" { value = terraform_data.x.output }\n",
    )
    .unwrap();
    ok(oxid(d, &["init"]));
    ok(oxid(d, &["apply", "-auto-approve"]));
    let want = serde_json::json!({
        "terraform_data.a": null,
        "terraform_data.b": ["terraform_data.a"],
        "terraform_data.c": ["terraform_data.a", "terraform_data.b"],
        "terraform_data.d": [
            "module.m.terraform_data.x", "terraform_data.a", "terraform_data.b", "terraform_data.c"
        ],
        "terraform_data.e": [
            "module.m.terraform_data.free", "module.m.terraform_data.x", "terraform_data.a",
            "terraform_data.b", "terraform_data.c"
        ],
        "terraform_data.f": ["data.terraform_remote_state.o"],
        "module.m.terraform_data.free": null,
        "module.m.terraform_data.x": ["terraform_data.a", "terraform_data.b", "terraform_data.c"],
    });
    let state: serde_json::Value =
        serde_json::from_slice(&ok(oxid(d, &["state", "pull"])).stdout).unwrap();
    assert_eq!(state["terraform_version"], "1.11.5");
    let mut pulled = serde_json::Map::new();
    for r in state["resources"].as_array().unwrap() {
        let base = format!(
            "{}.{}",
            r["type"].as_str().unwrap(),
            r["name"].as_str().unwrap()
        );
        let address = match r["module"].as_str() {
            Some(m) => format!("{m}.{base}"),
            None => base,
        };
        pulled.insert(address, r["instances"][0]["dependencies"].clone());
    }
    assert_eq!(serde_json::Value::Object(pulled), want);
    let shown: serde_json::Value =
        serde_json::from_slice(&ok(oxid(d, &["show", "-json"])).stdout).unwrap();
    let root = &shown["values"]["root_module"];
    let mut objects = root["resources"].as_array().unwrap().clone();
    objects.extend(
        (root["child_modules"][0]["resources"].as_array())
            .unwrap()
            .clone(),
    );
    let mut depends_on = serde_json::Map::new();
    for r in objects {
        let address = r["address"].as_str().unwrap().to_string();
        depends_on.insert(address, r.get("depends_on").cloned().unwrap_or_default());
    }
    assert_eq!(serde_json::Value::Object(depends_on), want);
}
