//! The flags design 0007 adds: the plan modes (`-replace`, `-refresh-only`, `-exclude`,
//! `-exclude-file`), the `refresh` command, the no-op flags of section 5.6 and `-target-file`
//! are accepted and shown in `--help`.

use std::path::Path;
use std::process::{Command, Output, Stdio};

fn oxid(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir)
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .env_remove("TF_CLI_ARGS")
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

fn project() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let config = "resource \"terraform_data\" \"a\" {}\n";
    std::fs::write(dir.path().join("main.tf"), config).unwrap();
    dir
}

#[test]
fn test_plan_modes_are_accepted() {
    let dir = project();
    std::fs::write(dir.path().join("e.txt"), "terraform_data.a\n").unwrap();
    // A saved plan is applied as made: its plan options are refused with it, before anything.
    let out = oxid(
        dir.path(),
        &["apply", "-replace=terraform_data.a", "plan.bin"],
    );
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{err}");
    assert!(
        err.contains("-replace cannot be used with a saved plan"),
        "{err}"
    );
    assert!(!dir.path().join(".oxid").exists(), "opened state");

    let init = oxid(dir.path(), &["init"]);
    assert!(
        init.status.success(),
        "{}",
        String::from_utf8_lossy(&init.stderr)
    );
    let cases: [&[&str]; 8] = [
        &["apply", "-auto-approve"],
        &["plan", "-replace=terraform_data.a"],
        &["plan", "-refresh-only"],
        &["plan", "-exclude=terraform_data.a"],
        &["plan", "-destroy", "-exclude=terraform_data.a"],
        &["plan", "-exclude-file=e.txt"],
        &["apply", "-auto-approve", "-exclude-file=e.txt"],
        &["destroy", "-auto-approve", "-exclude=terraform_data.a"],
    ];
    for args in cases {
        let out = oxid(dir.path(), args);
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{args:?}: {err}");
        assert!(
            !err.contains("flag provided but not defined"),
            "{args:?}: {err}"
        );
    }
}

#[test]
fn test_no_op_flags_are_accepted_and_shown() {
    let dir = project();
    let out = oxid(
        dir.path(),
        &[
            "validate",
            "-no-tests",
            "-show-sensitive",
            "-consolidate-warnings=false",
            "-consolidate-errors",
            "-deprecation=module:none",
        ],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    for command in ["plan", "apply", "destroy", "validate"] {
        let help = oxid(dir.path(), &[command, "--help"]);
        let help = String::from_utf8_lossy(&help.stdout);
        for mode in ["replace", "refresh-only", "exclude", "exclude-file"] {
            let shown = [" ", "["]
                .iter()
                .any(|end| help.contains(&format!("--{mode}{end}")));
            assert_eq!(shown, command != "validate", "{command} --help and {mode}");
        }
        for shown in ["show-sensitive", "consolidate-warnings", "deprecation"] {
            assert!(help.contains(shown), "{command} --help hides {shown}");
        }
    }
    let help = oxid(dir.path(), &["--help"]);
    assert!(String::from_utf8_lossy(&help.stdout).contains("\n  refresh "));
    let help = oxid(dir.path(), &["plan", "--help"]);
    assert!(String::from_utf8_lossy(&help.stdout).contains("target-file"));
    let help = oxid(dir.path(), &["validate", "--help"]);
    assert!(String::from_utf8_lossy(&help.stdout).contains("no-tests"));
}
