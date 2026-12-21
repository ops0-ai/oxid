//! The plan-mode flags of design 0007 that are parsed but not built yet (`-replace`,
//! `-refresh-only`, `-exclude`, `-exclude-file`, `-target-file`) are refused before the command
//! touches anything, in the words used when they were unknown flags; never silently ignored.

use std::process::{Command, Stdio};

#[test]
fn test_unbuilt_plan_modes_are_refused_before_anything() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("main.tf"),
        "resource \"terraform_data\" \"a\" {}\n",
    )
    .unwrap();
    let cases: [&[&str]; 7] = [
        &["plan", "-replace=terraform_data.a"],
        &["plan", "-refresh-only"],
        &["plan", "-exclude=terraform_data.a"],
        &["plan", "-target-file=t.txt"],
        &["apply", "-auto-approve", "-exclude-file=e.txt"],
        &[
            "apply",
            "-auto-approve",
            "-replace=terraform_data.a",
            "plan.bin",
        ],
        &["destroy", "-auto-approve", "-exclude=terraform_data.a"],
    ];
    for args in cases {
        let out = Command::new(env!("CARGO_BIN_EXE_oxid"))
            .current_dir(dir.path())
            .args(args)
            .env("NO_COLOR", "1")
            .env_remove("OXID_DATABASE_URL")
            .stdin(Stdio::null())
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{args:?}: {err}");
        assert!(
            err.contains("flag provided but not defined: -"),
            "{args:?}: {err}"
        );
        assert!(!dir.path().join(".oxid").exists(), "{args:?} opened state");
    }
}
