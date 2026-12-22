//! The language probe set (design 0007, section 10.3): the side-by-side cases of the 0.10
//! language analysis, committed as `tests/fixtures/probe/<case>/`. Each case either matches
//! OpenTofu or is refused by oxid by design:
//!
//! - `expected.txt`: `tofu plan -detailed-exitcode` (OpenTofu 1.11.5), normalized by
//!   [`normalize`]. oxid's plan of the same directory must normalize to the same text.
//!   `recorded_expectations_match_tofu` re-runs tofu when it is on PATH and checks the file is
//!   still what tofu prints; `OXID_PROBE_RECORD=1` rewrites the files from tofu instead.
//! - `refused.txt`: a construct oxid keeps refusing in 0.10. Its first line is the command that
//!   must refuse (`init` or `plan`), and every other line must appear in what oxid prints.
//! - `plan.args`: extra `plan` arguments, given to both tools.
//!
//! The providers (random 3.9.1, local 2.9.1, pinned, and the built-in `terraform_data`) are
//! downloaded from the registries, so these tests need registry access (section 10.2). A case
//! using another provider must add it to the warm-up in `recorded_expectations_match_tofu`.

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/probe")
}

fn copy_dir(from: &Path, to: &Path) {
    for entry in std::fs::read_dir(from).unwrap().flatten() {
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            std::fs::create_dir_all(&target).unwrap();
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// The case copied into a new directory: both tools write into the directory they run in.
fn copy(case: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    copy_dir(&fixtures().join(case), dir.path());
    dir
}

fn plan_args(case: &str) -> Vec<String> {
    std::fs::read_to_string(fixtures().join(case).join("plan.args"))
        .unwrap_or_default()
        .split_whitespace()
        .map(String::from)
        .collect()
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

/// `program args` in `dir`, under an empty environment but `PATH`: neither the caller's `TF_*`,
/// `OXID_*` or `OTEL_*` variables nor a `~/.tofurc` (mirrors, caches, credentials) reach it.
fn run(program: &str, dir: &Path, args: &[&str], env: &[(&str, &Path)]) -> Output {
    let mut cmd = Command::new(program);
    cmd.current_dir(dir)
        .args(args)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOME", dir)
        .env("TF_CLI_CONFIG_FILE", "/dev/null")
        .env("NO_COLOR", "1")
        .env("TF_IN_AUTOMATION", "1")
        .env("CHECKPOINT_DISABLE", "1")
        .stdin(Stdio::null());
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd.output().unwrap()
}

fn oxid(dir: &Path, args: &[&str]) -> Output {
    run(env!("CARGO_BIN_EXE_oxid"), dir, args, &[])
}

/// A block of lines up to the first empty one.
fn block(lines: &[&str]) -> Vec<String> {
    lines
        .iter()
        .take_while(|l| !l.trim().is_empty())
        .map(|l| l.to_string())
        .collect()
}

/// The plan itself: the actions with their `Plan:` line, then the output changes, or the
/// output changes alone, or "No changes.". The header naming the tool, progress lines
/// ("Reading...", "Preparing import...") and the closing advice are left out.
fn plan_section(lines: &[&str]) -> Vec<String> {
    // The second header is a plan that then failed (a postcondition, say).
    if let Some(i) = lines.iter().position(|l| {
        l.ends_with("will perform the following actions:")
            || l.ends_with("planned the following actions, but then encountered a problem:")
    }) {
        let body = &lines[i + 1..];
        let end = body
            .iter()
            .position(|l| l.starts_with("Plan: "))
            .map_or(body.len(), |p| p + 1);
        let mut section: Vec<String> = body[..end].iter().map(|l| l.to_string()).collect();
        if let Some(j) = body[end..].iter().position(|l| *l == "Changes to Outputs:") {
            section.push(String::new());
            section.extend(block(&body[end + j..]));
        }
        return section;
    }
    if let Some(i) = lines.iter().position(|l| *l == "Changes to Outputs:") {
        return block(&lines[i..]);
    }
    if lines.iter().any(|l| l.starts_with("No changes.")) {
        return vec!["No changes.".to_string()];
    }
    Vec::new()
}

/// What is compared: the exit status, the plan and the diagnostics' summary lines (sorted:
/// the tools may report them in another order; see [`matches`]). Diagnostic details are not
/// compared, since oxid prints no source snippets.
fn normalize(status: &str, output: &str) -> String {
    let lines: Vec<&str> = output.lines().map(str::trim_end).collect();
    let mut out = vec![status.to_string(), "--- plan".to_string()];
    out.extend(plan_section(&lines));
    out.push("--- diagnostics".to_string());
    let mut diagnostics: Vec<String> = lines
        .iter()
        .filter(|l| l.starts_with("Warning: ") || l.starts_with("Error: "))
        .map(|l| l.to_string())
        .collect();
    diagnostics.sort();
    out.extend(diagnostics);
    out.join("\n") + "\n"
}

/// `init` (with `init_args`), then `plan -detailed-exitcode` (unless init failed), normalized,
/// and the raw output for failure messages.
fn plan_with(program: &str, case: &str, init_args: &[&str]) -> (String, String) {
    let dir = copy(case);
    let d = dir.path();
    let args = [&["init", "-input=false", "-no-color"][..], init_args].concat();
    let init = run(program, d, &args, &[]);
    if !init.status.success() {
        let status = format!("init exit {}", init.status.code().unwrap_or(-1));
        return (normalize(&status, &text(&init)), text(&init));
    }
    let extra = plan_args(case);
    let mut args = vec!["plan", "-input=false", "-no-color", "-detailed-exitcode"];
    args.extend(extra.iter().map(String::as_str));
    let plan = run(program, d, &args, &[]);
    let status = format!("exit {}", plan.status.code().unwrap_or(-1));
    (normalize(&status, &text(&plan)), text(&plan))
}

const RECORDED: &str = "# OpenTofu 1.11.5's plan, normalized by tests/language_probe_test.rs\n";

fn expected(case: &str) -> String {
    let path = fixtures().join(case).join("expected.txt");
    let recorded = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("{}: {e} (record it: OXID_PROBE_RECORD=1)", path.display()));
    recorded
        .strip_prefix(RECORDED)
        .unwrap_or(&recorded)
        .to_string()
}

fn refusal(case: &str) -> Option<String> {
    std::fs::read_to_string(fixtures().join(case).join("refused.txt")).ok()
}

/// Whether oxid's normalized result matches tofu's: the same status and plan, and one oxid
/// diagnostic per tofu diagnostic, of the same severity and holding tofu's summary (oxid puts
/// the address before it and the detail after it on one line: "Error: terraform_data.a:
/// Resource postcondition failed: bad").
fn matches(oxid: &str, tofu: &str) -> bool {
    let split = |s: &'static str, t: &str| -> (String, Vec<String>) {
        let (head, diags) = t.split_once(s).unwrap_or((t, ""));
        (head.to_string(), diags.lines().map(String::from).collect())
    };
    let (oxid_head, mut oxid_diags) = split("--- diagnostics\n", oxid);
    let (tofu_head, tofu_diags) = split("--- diagnostics\n", tofu);
    if oxid_head != tofu_head || oxid_diags.len() != tofu_diags.len() {
        return false;
    }
    tofu_diags.iter().all(|summary| {
        let found =
            oxid_diags
                .iter()
                .position(|d| match (summary.split_once(": "), d.split_once(": ")) {
                    (Some((severity, text)), Some((s, rest))) => {
                        s == severity && rest.contains(text)
                    }
                    _ => false,
                });
        found.map(|i| oxid_diags.swap_remove(i)).is_some()
    })
}

/// oxid on `case` matches OpenTofu's recorded plan, or refuses as `refused.txt` says.
fn probe(case: &str) {
    let Some(spec) = refusal(case) else {
        let (got, raw) = plan_with(env!("CARGO_BIN_EXE_oxid"), case, &[]);
        let want = expected(case);
        assert!(
            matches(&got, &want),
            "{case}: oxid differs from OpenTofu.\noxid:\n{got}\nOpenTofu 1.11.5:\n{want}\n\
             oxid printed:\n{raw}"
        );
        return;
    };
    let mut lines = spec.lines();
    let stage = lines.next().unwrap();
    let dir = copy(case);
    let d = dir.path();
    let init = oxid(d, &["init", "-input=false", "-no-color"]);
    let refused = match stage {
        "init" => init,
        "plan" => {
            assert!(init.status.success(), "{case}: init:\n{}", text(&init));
            let extra = plan_args(case);
            let mut args = vec!["plan", "-input=false", "-no-color"];
            args.extend(extra.iter().map(String::as_str));
            oxid(d, &args)
        }
        other => panic!("{case}/refused.txt: unknown stage {other:?}"),
    };
    let t = text(&refused);
    assert_eq!(refused.status.code(), Some(1), "{case}: {stage}:\n{t}");
    for needle in lines.filter(|l| !l.is_empty()) {
        assert!(t.contains(needle), "{case}: {needle:?} not in:\n{t}");
    }
}

/// One test per case (so each can wait for the track that makes it pass), and [`CASES`].
macro_rules! probes {
    ($($(#[$attr:meta])* $name:ident => $case:literal;)*) => {
        const CASES: &[&str] = &[$($case),*];
        $(
            $(#[$attr])*
            #[test]
            fn $name() {
                probe($case);
            }
        )*
    };
}

probes! {
    // Section 4.10: refused at plan, by the expansion, naming the instance.
    #[ignore = "0.10: needs A and B"]
    probe_01_ephemeral_resource => "01_ephemeral_resource";
    // Zero instances: nothing is refused, and the plan matches tofu.
    #[ignore = "0.10: needs A and B"]
    probe_01b_ephemeral_resource_count_zero => "01b_ephemeral_resource_count_zero";
    #[ignore = "0.10: needs A and B"]
    probe_02_ephemeral_variable => "02_ephemeral_variable";
    // Section 4.1's sink check: an ephemeral value in a resource argument.
    #[ignore = "0.10: needs A, B and C1"]
    probe_02b_ephemeral_variable_in_resource => "02b_ephemeral_variable_in_resource";
    #[ignore = "0.10: needs A, B, C2 and D"]
    probe_03_check_assert => "03_check_assert";
    #[ignore = "0.10: needs A, B, C2 and D"]
    probe_04_check_scoped_data => "04_check_scoped_data";
    #[ignore = "0.10: needs A, B, C2 and D"]
    probe_05_import => "05_import";
    #[ignore = "0.10: needs A, B, C2 and D"]
    probe_06_import_for_each => "06_import_for_each";
    #[ignore = "0.10: needs A"]
    probe_07_local_exec => "07_local_exec";
    // L-09 is a stretch item (section 11.3) with no track of its own.
    #[ignore = "0.10 stretch (design 0007 section 11.3): provider for_each, no track"]
    probe_08_provider_for_each => "08_provider_for_each";
    #[ignore = "0.10: needs A and B"]
    probe_09_enabled_resource => "09_enabled_resource";
    #[ignore = "0.10: needs A and B"]
    probe_10_enabled_module => "10_enabled_module";
    // L-10 is a stretch item: until it lands, early evaluation stays refused at init.
    probe_11_early_eval_module_source => "11_early_eval_module_source";
    // Section 4.9: init would read the backend, and refuses its non-literal `path`.
    #[ignore = "0.10: needs A and E1"]
    probe_12_backend_variable => "12_backend_variable";
    // Section 3.2: override files stay refused at load.
    probe_13_override_file => "13_override_file";
    #[ignore = "0.10: needs B"]
    probe_14_terraform_functions => "14_terraform_functions";
    probe_15_templatestring => "15_templatestring";
    // L-18 is later: base64gzip stays refused.
    probe_15b_base64gzip => "15b_base64gzip";
    // A failing postcondition on `self`, refused at plan by both; tofu also prints the plan it
    // made before the failure, under "planned the following actions, but then encountered a
    // problem:", and oxid does not.
    #[ignore = "0.10: no track owns printing the plan before a failed postcondition"]
    probe_16_self_postcondition => "16_self_postcondition";
    #[ignore = "0.10: needs B and C1"]
    probe_17_terraform_applying => "17_terraform_applying";
    probe_18_variable_validation_refs => "18_variable_validation_refs";
    probe_19_deprecated_variable_unset => "19_deprecated_variable_unset";
    #[ignore = "0.10: needs A"]
    probe_26_removed_provisioner => "26_removed_provisioner";
    #[ignore = "0.10: needs C2 and E1"]
    probe_27_exclude => "27_exclude";
    #[ignore = "0.10: needs A and B"]
    probe_31_ephemeral_output => "31_ephemeral_output";
    #[ignore = "0.10: needs A, B, C2 and D"]
    probe_37_import_into_module => "37_import_into_module";
    #[ignore = "0.10: needs A, B and E1"]
    probe_49_deprecated_output => "49_deprecated_output";
    #[ignore = "0.10: needs D"]
    probe_54_sensitive_paths => "54_sensitive_paths";
    #[ignore = "0.10: needs A and B"]
    probe_71_enabled_reference => "71_enabled_reference";
    #[ignore = "0.10: needs A, B and E1"]
    probe_72_deprecated_variable_set => "72_deprecated_variable_set";
    // A failing assertion in .tf.json: tofu's warning.
    #[ignore = "0.10: needs A, B, C2 and D"]
    probe_73_check_tf_json => "73_check_tf_json";
}

#[test]
fn diagnostics_match_by_severity_and_summary() {
    let tofu = "exit 1\n--- plan\n--- diagnostics\nError: Alpha\nWarning: Beta\n";
    let oxid = "exit 1\n--- plan\n--- diagnostics\nError: a.b: Alpha: detail\nWarning: Beta\n";
    assert!(matches(oxid, tofu));
    assert!(
        !matches(tofu, oxid),
        "tofu's summary must be held by oxid's line"
    );
    let swapped = "exit 1\n--- plan\n--- diagnostics\nError: Beta\nWarning: Alpha\n";
    assert!(!matches(swapped, tofu), "the severity must match");
    assert!(!matches(
        "exit 1\n--- plan\n--- diagnostics\nError: Alpha\n",
        tofu
    ));
    assert!(!matches(&oxid.replace("exit 1", "exit 0"), tofu));
}

#[test]
fn every_probe_case_has_a_test() {
    let mut dirs: Vec<String> = std::fs::read_dir(fixtures())
        .unwrap()
        .flatten()
        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    dirs.sort();
    let mut cases: Vec<&str> = CASES.to_vec();
    cases.sort();
    assert_eq!(dirs, cases);
    for case in CASES {
        let has_refusal = refusal(case).is_some();
        let has_expected = fixtures().join(case).join("expected.txt").exists();
        assert!(
            has_refusal != has_expected,
            "{case}: needs exactly one of expected.txt and refused.txt"
        );
    }
}

/// The recorded `expected.txt` files are still what OpenTofu 1.11 prints (or, with
/// `OXID_PROBE_RECORD=1`, are rewritten from it). Skipped without tofu, except under CI.
#[test]
fn recorded_expectations_match_tofu() {
    let version = Command::new("tofu")
        .arg("version")
        .output()
        .ok()
        .map(|o| String::from_utf8_lossy(&o.stdout).to_string());
    let Some(version) = version else {
        let ci = std::env::var("CI").is_ok_and(|v| !v.is_empty() && v != "false");
        assert!(!ci, "tofu is not on PATH under CI");
        eprintln!("skipped: tofu is not on PATH");
        return;
    };
    if !version.starts_with("OpenTofu v1.11.5\n") {
        let ci = std::env::var("CI").is_ok_and(|v| !v.is_empty() && v != "false");
        assert!(!ci, "CI must run OpenTofu 1.11.5, not {version}");
        eprintln!("skipped: the expectations are OpenTofu 1.11.5's, not {version}");
        return;
    }
    let record = std::env::var_os("OXID_PROBE_RECORD").is_some();
    // Every provider the cases use, downloaded once: each case's init then reads them from
    // -plugin-dir and asks no registry (its lookups sometimes stall for minutes).
    let cache = tempfile::tempdir().unwrap();
    let warm = tempfile::tempdir().unwrap();
    let providers = "terraform {\n  required_providers {\n    random = { source = \"hashicorp/random\", version = \"= 3.9.1\" }\n    local  = { source = \"hashicorp/local\", version = \"= 2.9.1\" }\n  }\n}\n";
    std::fs::write(warm.path().join("main.tf"), providers).unwrap();
    let env = [("TF_PLUGIN_CACHE_DIR", cache.path())];
    // Retried: a download reset by the network is not what this test checks.
    let init = || {
        run(
            "tofu",
            warm.path(),
            &["init", "-input=false", "-no-color"],
            &env,
        )
    };
    let installed = (0..3).any(|_| init().status.success());
    assert!(installed, "tofu init failed 3 times (registry access?)");
    let plugin_dir = format!("-plugin-dir={}", cache.path().display());
    let mut differ = Vec::new();
    for case in CASES {
        let started = std::time::Instant::now();
        let (got, raw) = plan_with("tofu", case, &[&plugin_dir]);
        eprintln!("{case}: {:.1?}", started.elapsed());
        if refusal(case).is_some() {
            // What oxid refuses by design, tofu plans.
            let planned = got.starts_with("exit 0\n") || got.starts_with("exit 2\n");
            if !planned {
                differ.push(format!("{case}: tofu does not plan it:\n{raw}"));
            }
        } else if record {
            let path = fixtures().join(case).join("expected.txt");
            std::fs::write(path, format!("{RECORDED}{got}")).unwrap();
        } else if got != expected(case) {
            differ.push(format!("{case}:\n{got}\ntofu printed:\n{raw}"));
        }
    }
    assert!(differ.is_empty(), "{}", differ.join("\n\n"));
}
