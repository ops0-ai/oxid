//! The flags design 0007 adds. The plan modes not built yet (`-replace`, `-refresh-only`,
//! `-exclude`, `-exclude-file`) are refused before the command touches anything, in the words
//! used when they were unknown flags, never silently ignored, and do not show in `--help`; the
//! no-op flags of section 5.6 and `-target-file` are accepted and shown.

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
fn test_unbuilt_plan_modes_are_refused_before_anything() {
    let dir = project();
    std::fs::write(dir.path().join("e.txt"), "terraform_data.a\n").unwrap();
    let cases: [&[&str]; 8] = [
        &["plan", "-replace=terraform_data.a"],
        &["plan", "-refresh-only"],
        &["plan", "-exclude=terraform_data.a"],
        &["plan", "-destroy", "-exclude=terraform_data.a"],
        &["plan", "-exclude-file=e.txt"],
        &["apply", "-auto-approve", "-exclude-file=e.txt"],
        &["apply", "-replace=terraform_data.a", "plan.bin"],
        &["destroy", "-auto-approve", "-exclude=terraform_data.a"],
    ];
    for args in cases {
        let out = oxid(dir.path(), args);
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{args:?}: {err}");
        let refused = "flag provided but not defined: -";
        assert!(err.contains(refused), "{args:?}: {err}");
        assert!(
            err.contains("For more help, run: oxid --help"),
            "{args:?}: {err}"
        );
        assert!(!dir.path().join(".oxid").exists(), "{args:?} opened state");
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
        for hidden in ["replace", "refresh-only", "exclude"] {
            assert!(!help.contains(hidden), "{command} --help shows {hidden}");
        }
        for shown in ["show-sensitive", "consolidate-warnings", "deprecation"] {
            assert!(help.contains(shown), "{command} --help hides {shown}");
        }
    }
    let help = oxid(dir.path(), &["plan", "--help"]);
    assert!(String::from_utf8_lossy(&help.stdout).contains("target-file"));
    let help = oxid(dir.path(), &["validate", "--help"]);
    assert!(String::from_utf8_lossy(&help.stdout).contains("no-tests"));
}
