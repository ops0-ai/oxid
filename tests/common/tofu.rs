//! Terraform and OpenTofu checks of a state oxid exported. A test file includes it with
//! `#[path = "common/tofu.rs"] mod tofu;`, so files that do not use it compile without it.

use std::path::Path;
use std::process::{Command, Output, Stdio};

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

/// Terraform's `OS_ARCH` platform name of this machine.
fn platform() -> String {
    let os = match std::env::consts::OS {
        "macos" => "darwin",
        other => other,
    };
    let arch = match std::env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "amd64",
        other => other,
    };
    format!("{os}_{arch}")
}

/// A provider directory for `-plugin-dir` holding the binaries oxid installed, under both
/// registry hosts (Terraform reads `hashicorp/x` from registry.terraform.io, OpenTofu from
/// registry.opentofu.org), so neither downloads anything.
fn plugin_dir(project: &Path, into: &Path) {
    let cached = project.join(".oxid/providers/registry.terraform.io/hashicorp");
    // None installed: a configuration of built-in resources only.
    let Ok(providers) = std::fs::read_dir(cached) else {
        return;
    };
    for provider in providers.flatten() {
        for version in std::fs::read_dir(provider.path()).unwrap().flatten() {
            for file in std::fs::read_dir(version.path()).unwrap().flatten() {
                let name = file.file_name().to_string_lossy().to_string();
                if !name.starts_with("terraform-provider-") {
                    continue;
                }
                for host in ["registry.terraform.io", "registry.opentofu.org"] {
                    let dir = into
                        .join(host)
                        .join("hashicorp")
                        .join(provider.file_name())
                        .join(version.file_name())
                        .join(platform());
                    std::fs::create_dir_all(&dir).unwrap();
                    std::fs::copy(file.path(), dir.join(&name)).unwrap();
                }
            }
        }
    }
}

/// `tool` (terraform or tofu) plans no changes with the exported state, run in a new
/// directory holding only `files` (relative path and contents: the configuration and any file
/// it reads), the state and the providers oxid installed in `project`. Returns the tool's
/// version, or `None` when it is not on PATH.
pub fn plans_no_changes(
    tool: &str,
    project: &Path,
    files: &[(&str, &[u8])],
    tfstate: &[u8],
) -> Option<String> {
    let version = Command::new(tool).arg("version").output().ok()?;
    let version = String::from_utf8_lossy(&version.stdout)
        .lines()
        .next()
        .unwrap_or_default()
        .to_string();
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    for (path, contents) in files {
        let path = d.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, contents).unwrap();
    }
    std::fs::write(d.join("terraform.tfstate"), tfstate).unwrap();
    plugin_dir(project, &d.join("plugins"));
    let run = |args: &[&str]| {
        Command::new(tool)
            .current_dir(d)
            .args(args)
            .env("TF_IN_AUTOMATION", "1")
            .env("CHECKPOINT_DISABLE", "1")
            .env("NO_COLOR", "1")
            .env_remove("TF_WORKSPACE")
            .stdin(Stdio::null())
            .output()
            .unwrap()
    };
    let init = run(&["init", "-input=false", "-no-color", "-plugin-dir=plugins"]);
    assert!(init.status.success(), "{version} init:\n{}", text(&init));
    // Without refresh too: the state as exported, marks included, is what is compared (a CI
    // check right after a migration may plan so).
    for refresh in ["-refresh=true", "-refresh=false"] {
        let plan = run(&[
            "plan",
            "-detailed-exitcode",
            "-input=false",
            "-lock=false",
            "-no-color",
            refresh,
        ]);
        // Terraform 1.5 saves no marks the provider schema gives (OpenTofu 1.11 does, and the
        // export writes them), so it plans updates that only drop those: no value changes.
        let plan_text = text(&plan);
        let marks_only = version.starts_with("Terraform v1.5.")
            && plan.status.code() == Some(2)
            && plan_text.contains("Plan: 0 to add, ")
            && plan_text.contains(" to change, 0 to destroy.")
            && !plan_text.contains(" -> ")
            && !plan_text.contains("Changes to Outputs")
            && !plan_text.lines().any(|l| {
                let l = l.trim_start();
                l.starts_with("+ ") || l.starts_with("- ")
            });
        assert!(
            plan.status.code() == Some(0) || marks_only,
            "{version} plans changes ({refresh}) with the exported state:\n{plan_text}"
        );
    }
    eprintln!("{version}: no changes");
    Some(version)
}

/// Under CI (as `common::pg_url`) the Terraform/OpenTofu check must run, not pass by skipping.
pub fn require_checked(checked: &[String]) {
    if checked.is_empty() {
        let ci = std::env::var("CI").is_ok_and(|v| !v.is_empty() && v != "false");
        assert!(!ci, "neither terraform nor tofu is on PATH under CI");
        eprintln!("skipped: neither terraform nor tofu is on PATH");
    }
}
