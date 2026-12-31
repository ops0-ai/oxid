//! Design 0010 (8.1), owned by track V: the verify runner: reference binary, temporary directory and environment.
//!
//! The refusals and the environment use a fake `tofu` (a shell script); the parity runs use the
//! `tofu` on PATH (OpenTofu 1.11), and `VERIFY_TOFU_1_12` when set, on
//! `tests/fixtures/verify/workspaces/builtin` (built-in `terraform_data` only: no provider is
//! downloaded). Under CI a missing `tofu` fails.

#![cfg(unix)]

mod common;

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use serde_json::Value;

const CANARY: &str = "OXID_CANARY_5d0c4f7e-9a8b-4c3d-8e2f-1a6b7c8d9e0f";

struct Project {
    _tmp: tempfile::TempDir,
    dir: PathBuf,
    /// verify's `$TMPDIR`.
    tmpdir: PathBuf,
}

impl Project {
    /// The fixture copied into a new directory, applied by oxid (no provider).
    fn applied() -> Project {
        let p = Project::copied();
        for args in [&["init"][..], &["apply", "-auto-approve"]] {
            let out = p.oxid(args, &[]);
            assert!(out.status.success(), "{args:?}: {}", text(&out));
        }
        p
    }

    fn copied() -> Project {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("project");
        copy(&fixture(), &dir);
        let tmpdir = tmp.path().join("tmp");
        std::fs::create_dir(&tmpdir).unwrap();
        Project {
            _tmp: tmp,
            dir,
            tmpdir,
        }
    }

    fn oxid(&self, args: &[&str], env: &[(&str, &str)]) -> Output {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
        cmd.current_dir(&self.dir)
            .args(["-c", ".", "-w", ".oxid"])
            .args(args)
            .env("NO_COLOR", "1")
            .env("OXID_AGENT_DETECT", "0")
            .env("TMPDIR", &self.tmpdir)
            .env("TF_CLI_CONFIG_FILE", "/dev/null")
            .env("CHECKPOINT_DISABLE", "1");
        for var in [
            "OXID_DATABASE_URL",
            "OXID_DATABASE_SCHEMA",
            "OXID_WORKSPACE",
            "OXID_REFERENCE_BIN",
            "OXID_AGENT_ID",
            "TF_WORKSPACE",
            "TF_ENCRYPTION",
            "TF_PLUGIN_CACHE_DIR",
        ]
        .iter()
        .chain(common::CI_VARS)
        {
            cmd.env_remove(var);
        }
        for (k, v) in env {
            cmd.env(k, v);
        }
        cmd.output().unwrap()
    }

    /// `migration verify -json` with `args`: (exit code, report or error document, output).
    fn verify(&self, args: &[&str], env: &[(&str, &str)]) -> (i32, Value, Output) {
        let mut all = vec!["migration", "verify", "-json"];
        all.extend(args);
        let out = self.oxid(&all, env);
        let doc =
            serde_json::from_slice(&out.stdout).unwrap_or_else(|e| panic!("{e}: {}", text(&out)));
        (out.status.code().unwrap_or(-1), doc, out)
    }

    /// verify's directories left in `$TMPDIR`.
    fn left(&self) -> Vec<PathBuf> {
        std::fs::read_dir(&self.tmpdir)
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                p.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("oxid-verify-")
            })
            .collect()
    }

    /// The fake `tofu`: prints `version_text` for `version`, writes its environment, arguments
    /// and the files of its directory to `env.txt` and fails for anything else.
    fn fake_tofu(&self, version_text: &str) -> PathBuf {
        let bin = self.dir.parent().unwrap().join("fake-tofu");
        let dump = self.dir.parent().unwrap().join("env.txt");
        std::fs::write(
            &bin,
            format!(
                "#!/bin/sh\nif [ \"$1\" = version ]; then echo '{version_text}'; exit 0; fi\n\
                 if [ \"$1\" = init ] && [ -n \"$FAKE_INIT_BACKEND\" ]; then mkdir -p .terraform; \
                 printf '{{\"backend\":{{\"type\":\"%s\",\"config\":{{}}}}}}' \"$FAKE_INIT_BACKEND\" \
                 > .terraform/terraform.tfstate; exit 0; fi\n\
                 env > '{d}'\necho \"args: $*\" >> '{d}'\nfind . >> '{d}'\nexit 3\n",
                d = dump.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        bin
    }

    fn dumped_env(&self) -> String {
        std::fs::read_to_string(self.dir.parent().unwrap().join("env.txt")).unwrap_or_default()
    }
}

fn fixture() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/verify/workspaces/builtin")
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap().flatten() {
        let dest = to.join(e.file_name());
        match e.file_type().unwrap().is_dir() {
            true => copy(&e.path(), &dest),
            false => {
                std::fs::copy(e.path(), dest).unwrap();
            }
        }
    }
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

fn code(doc: &Value) -> &str {
    doc["error"]["code"].as_str().unwrap_or_default()
}

#[test]
fn terraform_and_unknown_versions_are_refused() {
    let p = Project::applied();
    for (version, says) in [
        ("Terraform v1.5.7", "Terraform"),
        ("OpenTofu v1.13.0", "1.13.0"),
        ("OpenTofu v1.10.6", "1.10.6"),
        ("something else", "not an OpenTofu version"),
    ] {
        let bin = p.fake_tofu(version);
        let (exit, doc, out) = p.verify(&["-reference", bin.to_str().unwrap()], &[]);
        assert_eq!(exit, 1, "{version}: {}", text(&out));
        assert_eq!(code(&doc), "verify_reference", "{version}: {doc}");
        assert!(
            doc["error"]["message"].as_str().unwrap().contains(says),
            "{doc}"
        );
    }
    // An unpinned release is never downloaded.
    let (exit, doc, _) = p.verify(&["-reference-version", "1.11.4"], &[]);
    assert_eq!((exit, code(&doc)), (1, "verify_reference"), "{doc}");
    // No reference named.
    let (exit, doc, _) = p.verify(&[], &[]);
    assert_eq!((exit, code(&doc)), (1, "verify_reference"), "{doc}");
    // A pin asked for and another binary given.
    let bin = p.fake_tofu("OpenTofu v1.11.5");
    let (_, doc, _) = p.verify(
        &[
            "-reference",
            bin.to_str().unwrap(),
            "-reference-version",
            "1.12.16",
        ],
        &[],
    );
    assert_eq!(code(&doc), "verify_reference", "{doc}");
    assert!(p.left().is_empty());
}

#[test]
fn agent_mode_accepts_only_the_pinned_download() {
    let p = Project::applied();
    let bin = p.fake_tofu("OpenTofu v1.11.5");
    let agent = [("OXID_AGENT_ID", "test-agent")];
    let (_, doc, _) = p.verify(&["-reference", bin.to_str().unwrap()], &agent);
    assert_eq!(code(&doc), "verify_reference", "{doc}");
    let env = [agent[0], ("OXID_REFERENCE_BIN", bin.to_str().unwrap())];
    let (_, doc, _) = p.verify(&[], &env);
    assert_eq!(code(&doc), "verify_reference", "{doc}");
    let (_, doc, _) = p.verify(&["-keep", "-reference-version", "1.11.5"], &agent);
    assert_eq!(code(&doc), "approval_required", "{doc}");
    assert!(
        p.dumped_env().is_empty(),
        "the binary never ran past `version`"
    );
}

/// The reference's environment carries none of oxid's secrets, no trace log and no CLI
/// overrides; verify's directory is gone after a failed step.
#[test]
fn the_reference_gets_no_secret_and_the_directory_goes() {
    let p = Project::applied();
    let bin = p.fake_tofu("OpenTofu v1.11.5");
    let log = p.dir.parent().unwrap().join("trace.log");
    let env = [
        ("OXID_STATE_PASSPHRASE", CANARY),
        ("OXID_STATE_PASSPHRASE_CANARY", CANARY),
        ("OXID_DATABASE_URL_UNUSED", CANARY),
        ("OXID_SOMETHING_PASSWORD", CANARY),
        ("TF_LOG", "trace"),
        ("TF_LOG_PATH", log.to_str().unwrap()),
        ("TF_CLI_ARGS_plan", "-refresh=false"),
        ("TF_DATA_DIR", "/nonexistent"),
        ("TF_WORKSPACE", ""),
        ("KEEP_ME", "kept"),
    ];
    let (exit, doc, out) = p.verify(&["-reference", bin.to_str().unwrap()], &env);
    assert_eq!(exit, 1, "{}", text(&out));
    assert!(
        doc["error"]["message"]
            .as_str()
            .unwrap()
            .contains("`init` failed"),
        "{doc}"
    );
    let dumped = p.dumped_env();
    assert!(dumped.contains("KEEP_ME=kept"), "{dumped}");
    assert!(dumped.contains("CHECKPOINT_DISABLE=1"));
    assert!(
        dumped.contains("args: init -input=false -lock=false -no-color"),
        "{dumped}"
    );
    for gone in ["OXID_", "TF_LOG", "TF_CLI_ARGS", "TF_DATA_DIR", CANARY] {
        assert!(
            !dumped.contains(gone),
            "{gone} reached the reference:\n{dumped}"
        );
    }
    // The reference writes no trace log; oxid's own (TF_LOG_PATH is oxid's too) holds no canary.
    let own = std::fs::read_to_string(&log).unwrap_or_default();
    assert!(!own.contains(CANARY), "{own}");
    assert!(
        p.left().is_empty(),
        "the temporary directory is removed after a failure"
    );
    assert!(!text(&out).contains(CANARY));
}

/// The directory is new, 0700 and ours; another user's, a 0755 one and a symlink are never used
/// or removed; this user's stale one (over 24 hours) is, unless `-keep` kept it.
#[test]
fn temporary_directories_are_private_and_stale_ones_swept() {
    let p = Project::applied();
    let mk = |name: &str, mode: u32| {
        let d = p.tmpdir.join(name);
        std::fs::create_dir(&d).unwrap();
        if name.ends_with("dd") {
            std::fs::write(d.join("kept"), "").unwrap();
        }
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(mode)).unwrap();
        let old = Command::new("touch")
            .args(["-t", "202001010000"])
            .arg(&d)
            .status()
            .unwrap();
        assert!(old.success());
        d
    };
    let stale = mk("oxid-verify-00000000000000aa", 0o700);
    let open = mk("oxid-verify-00000000000000bb", 0o755);
    let kept = mk("oxid-verify-00000000000000dd", 0o700);
    let target = p.tmpdir.join("elsewhere");
    std::fs::create_dir(&target).unwrap();
    std::fs::write(target.join("keep"), "x").unwrap();
    std::os::unix::fs::symlink(&target, p.tmpdir.join("oxid-verify-00000000000000cc")).unwrap();
    let bin = p.fake_tofu("OpenTofu v1.11.5");
    let (exit, _, out) = p.verify(&["-reference", bin.to_str().unwrap()], &[]);
    assert_eq!(exit, 1, "{}", text(&out));
    assert!(!stale.exists(), "a killed verify's directory is removed");
    assert!(open.exists(), "a 0755 directory is not verify's");
    assert!(kept.exists(), "a -keep directory is the person's to remove");
    assert!(target.join("keep").exists(), "a symlink is not followed");
    let dumped = p.dumped_env();
    // The reference ran in a new directory under TMPDIR: it is in no argument, so look at PWD.
    let pwd = (dumped.lines())
        .find_map(|l| l.strip_prefix("PWD="))
        .unwrap_or_default();
    assert!(pwd.contains("/oxid-verify-"), "{dumped}");
    assert!(
        !pwd.contains("00000000000000"),
        "a pre-made directory is never used"
    );
}

/// A symlink out of the configuration is not copied.
#[test]
fn a_symlink_out_of_the_tree_is_skipped() {
    let p = Project::applied();
    std::os::unix::fs::symlink("/etc", p.dir.join("modules/child/etc")).unwrap();
    std::os::unix::fs::symlink("main.tf", p.dir.join("modules/child/inside.tf.txt")).unwrap();
    let bin = p.fake_tofu("OpenTofu v1.11.5");
    let (exit, _, _) = p.verify(&["-keep", "-reference", bin.to_str().unwrap()], &[]);
    assert_eq!(exit, 1);
    let listed = p.dumped_env();
    assert!(listed.contains("./modules/child/inside.tf.txt"), "{listed}");
    assert!(
        listed.contains("./zzzz_oxid_verify_override.tf"),
        "{listed}"
    );
    assert!(!listed.contains("./modules/child/etc"), "{listed}");
    assert!(
        !listed.contains("terraform.tfstate"),
        "no state file in the copied tree: {listed}"
    );
    // A failed run removes its directory even with -keep (kept on success only).
    assert!(p.left().is_empty());
}

// ─── parity runs against the real reference ─────────────────────────────────

/// The references to run against: `tofu` on PATH, and `VERIFY_TOFU_1_12`.
fn references() -> Vec<String> {
    let mut out = Vec::new();
    let on_path = Command::new("tofu").arg("version").output();
    if on_path.is_ok_and(|o| String::from_utf8_lossy(&o.stdout).starts_with("OpenTofu v1.1")) {
        out.push("tofu".to_string());
    }
    if let Ok(p) = std::env::var("VERIFY_TOFU_1_12") {
        out.push(p);
    }
    if out.is_empty() {
        let ci = std::env::var("CI").is_ok_and(|v| !v.is_empty() && v != "false");
        assert!(!ci, "tofu is not on PATH under CI");
        eprintln!("skipped: tofu is not on PATH");
    }
    out
}

/// A tofu-applied project imported into oxid.
fn imported(tofu: &str) -> Project {
    let p = Project::copied();
    let run = |args: &[&str]| {
        let o = Command::new(tofu)
            .current_dir(&p.dir)
            .args(args)
            .env("TF_CLI_CONFIG_FILE", "/dev/null")
            .env("CHECKPOINT_DISABLE", "1")
            .env("TF_VAR_secret", CANARY)
            .env_remove("TF_WORKSPACE")
            .output()
            .unwrap();
        assert!(o.status.success(), "{args:?}: {}", text(&o));
    };
    run(&["init", "-input=false", "-no-color"]);
    run(&["apply", "-auto-approve", "-input=false", "-no-color"]);
    let out = p.oxid(&["init"], &[]);
    assert!(out.status.success(), "oxid init: {}", text(&out));
    p
}

fn digest(path: &Path) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(std::fs::read(path).unwrap()))
}

/// oxid's rows, outputs and runs (the lock table changes while the export holds its lock).
fn rows(p: &Project) -> String {
    let out = p.oxid(&["state", "list"], &[]);
    let runs = p.oxid(
        &[
            "query",
            "SELECT operation, status FROM runs ORDER BY started_at",
        ],
        &[],
    );
    format!("{}{}", text(&out), String::from_utf8_lossy(&runs.stdout))
}

#[test]
fn the_same_plan_per_address_against_each_reference() {
    for reference in references() {
        let p = imported(&reference);
        let state = p.dir.join("terraform.tfstate");
        let (before_state, before_rows) = (digest(&state), rows(&p));
        let env = [("TF_VAR_secret", CANARY), ("TF_LOG", "trace")];
        // Without the fixture's accepted file: the one known difference, at its path.
        let (exit, doc, out) = p.verify(&["-reference", &reference], &env);
        assert_eq!(exit, 2, "{reference}: {doc}\n{}", text(&out));
        assert_eq!(doc["result"], "differs", "{doc}");
        assert_eq!(doc["summary"]["addresses"], 6, "{doc}");
        assert_eq!(doc["summary"]["equal"], 5, "{doc}");
        assert_eq!(doc["summary"]["destructive_differences"], 0, "{doc}");
        assert_eq!(
            doc["addresses"][0]["address"], "terraform_data.secret",
            "{doc}"
        );
        assert_eq!(
            doc["addresses"][0]["paths"][0]["path"],
            serde_json::json!(["output"])
        );
        assert!(text(&out).contains("terraform_data.secret: differs (oxid no-op, reference no-op)"));
        let accepted = fixture().join("accepted.json");
        let accepted = accepted.to_str().unwrap();
        let (exit, doc, out) = p.verify(&["-reference", &reference, "-accepted", accepted], &env);
        assert_eq!(exit, 0, "{reference}: {doc}\n{}", text(&out));
        assert_eq!(doc["result"], "accepted", "{doc}");
        assert_eq!(doc["summary"]["accepted"], 1, "{doc}");
        assert!(doc["stale_accepted"].as_array().unwrap().is_empty());
        assert_eq!(doc["reference"]["engine"], "opentofu");
        assert_eq!(doc["refresh"], true);
        assert!(!doc.to_string().contains(CANARY));
        assert!(!text(&out).contains(CANARY));
        assert!(p.left().is_empty(), "the temporary directory is removed");
        assert_eq!(
            digest(&state),
            before_state,
            "the source state is not touched"
        );
        assert_eq!(rows(&p), before_rows, "oxid's database is not changed");

        // A configuration change (a -var) both engines plan alike.
        let args = [
            "-reference",
            &reference,
            "-accepted",
            accepted,
            "-var",
            "greeting=changed",
        ];
        let (exit, doc, _) = p.verify(&args, &env);
        assert_eq!(exit, 0, "{doc}");
        assert_eq!(doc["result"], "accepted");

        // -keep keeps an owner-only directory holding the report.
        let (exit, doc, _) = p.verify(
            &["-reference", &reference, "-accepted", accepted, "-keep"],
            &env,
        );
        assert_eq!(exit, 0, "{doc}");
        let left = p.left();
        assert_eq!(left.len(), 1);
        let mode = std::fs::metadata(&left[0]).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o700);
        let kept = std::fs::read_to_string(left[0].join("out/report.json")).unwrap();
        assert!(kept.contains("\"result\": \"accepted\""));
        // The plans and the state copy hold the value (as any plan file does); the report and
        // the logs never.
        for log in ["logs/ref.log", "logs/oxid.log", "out/report.json"] {
            let body = std::fs::read_to_string(left[0].join(log)).unwrap_or_default();
            assert!(!body.contains(CANARY), "{log} holds the canary");
        }
        std::fs::remove_dir_all(&left[0]).unwrap();
    }
}

#[test]
fn an_accepted_file_is_read_and_a_stale_entry_warned() {
    for reference in references().into_iter().take(1) {
        let p = imported(&reference);
        let accepted = p.dir.join("accepted.json");
        std::fs::write(
            &accepted,
            r#"[{"address": "terraform_data.gone", "path": [], "reason": "test",
                 "accepted_by": "ci", "accepted_at": "2026-12-29", "reference": null}]"#,
        )
        .unwrap();
        let env = [("TF_VAR_secret", CANARY)];
        let args = [
            "-reference",
            &reference,
            "-accepted",
            accepted.to_str().unwrap(),
        ];
        let (exit, doc, _) = p.verify(&args, &env);
        assert_eq!(
            exit, 2,
            "the known difference is not accepted by this file: {doc}"
        );
        assert_eq!(doc["stale_accepted"][0]["address"], "terraform_data.gone");
        std::fs::write(&accepted, "{").unwrap();
        let (exit, _, _) = p.verify(&args, &env);
        assert_eq!(exit, 1, "an unreadable accepted file is an error");
    }
}

/// A user override file sorting after verify's, or a `cloud` block, would send the reference to
/// the real backend: refused before `init` runs. One sorting before verify's loses to it.
#[test]
fn an_override_of_the_backend_is_refused_before_init() {
    let s3 = "terraform {\n  backend \"s3\" {\n    bucket = \"b\"\n    key = \"k\"\n    region = \"eu-central-1\"\n  }\n}\n";
    let cloud = "terraform {\n  cloud {\n    organization = \"o\"\n    workspaces {\n      name = \"w\"\n    }\n  }\n}\n";
    let json = r#"{"terraform": {"backend": {"s3": {"bucket": "b", "key": "k", "region": "eu-central-1"}}}}"#;
    for (file, body, says) in [
        ("zzzzz_override.tf", s3, "\"s3\""),
        ("zzzzz_override.tf.json", json, "\"s3\""),
        ("zzzzz_override.tf", cloud, "`cloud` block"),
    ] {
        let p = Project::applied();
        std::fs::write(p.dir.join(file), body).unwrap();
        let bin = p.fake_tofu("OpenTofu v1.11.5");
        let (exit, doc, out) = p.verify(&["-reference", bin.to_str().unwrap()], &[]);
        assert_eq!(exit, 1, "{file}: {}", text(&out));
        let message = doc["error"]["message"].as_str().unwrap_or_default();
        assert!(
            message.contains("verify refuses to run the reference"),
            "{file}: {doc}"
        );
        assert!(message.contains(says), "{file}: {doc}");
        assert!(
            p.dumped_env().is_empty(),
            "{file}: the reference never ran init"
        );
        assert!(p.left().is_empty());
    }
    // Overrides sorting before verify's, and a file taking verify's own name, do not win.
    let p = Project::applied();
    std::fs::write(p.dir.join("zz_override.tf"), s3).unwrap();
    std::fs::write(p.dir.join("oxid_verify_override.tofu"), s3).unwrap();
    std::fs::write(p.dir.join("zzzz_oxid_verify_override.tofu"), s3).unwrap();
    let bin = p.fake_tofu("OpenTofu v1.11.5");
    let (exit, doc, _) = p.verify(&["-reference", bin.to_str().unwrap()], &[]);
    assert_eq!(exit, 1);
    assert!(
        doc["error"]["message"]
            .as_str()
            .unwrap()
            .contains("`init` failed"),
        "{doc}"
    );
    let listed = p.dumped_env();
    assert!(
        listed.contains("./zzzz_oxid_verify_override.tf\n"),
        "{listed}"
    );
    assert!(
        !listed.contains("./zzzz_oxid_verify_override.tofu"),
        "{listed}"
    );
}

/// After `init`, the backend OpenTofu recorded must be verify's local one.
#[test]
fn a_backend_init_did_not_record_as_verifys_is_refused() {
    let p = Project::applied();
    let bin = p.fake_tofu("OpenTofu v1.11.5");
    let (exit, doc, _) = p.verify(
        &["-reference", bin.to_str().unwrap()],
        &[("FAKE_INIT_BACKEND", "pg")],
    );
    assert_eq!(exit, 1, "{doc}");
    let message = doc["error"]["message"].as_str().unwrap_or_default();
    assert!(
        message.contains("initialized the backend pg instead of verify's"),
        "{doc}"
    );
    assert!(p.left().is_empty());
}

/// A `terraform_remote_state` of the source's backend kind is noted (both engines read it).
#[test]
fn a_remote_state_of_the_sources_kind_is_noted() {
    for reference in references().into_iter().take(1) {
        let p = Project::copied();
        std::fs::write(
            p.dir.join("other.tfstate"),
            r#"{"version": 4, "terraform_version": "1.11.5", "serial": 1, "lineage": "l", "outputs": {}, "resources": []}"#,
        )
        .unwrap();
        std::fs::write(
            p.dir.join("remote.tf"),
            "data \"terraform_remote_state\" \"other\" {\n  backend = \"local\"\n  config = {\n    path = \"other.tfstate\"\n  }\n}\n",
        )
        .unwrap();
        let p = {
            let run = |args: &[&str]| {
                let o = Command::new(&reference)
                    .current_dir(&p.dir)
                    .args(args)
                    .env("TF_CLI_CONFIG_FILE", "/dev/null")
                    .env("CHECKPOINT_DISABLE", "1")
                    .env_remove("TF_WORKSPACE")
                    .output()
                    .unwrap();
                assert!(o.status.success(), "{args:?}: {}", text(&o));
            };
            run(&["init", "-input=false", "-no-color"]);
            run(&["apply", "-auto-approve", "-input=false", "-no-color"]);
            let out = p.oxid(&["init"], &[]);
            assert!(out.status.success(), "oxid init: {}", text(&out));
            p
        };
        let accepted = fixture().join("accepted.json");
        let args = [
            "-reference",
            &reference,
            "-accepted",
            accepted.to_str().unwrap(),
        ];
        let (exit, doc, out) = p.verify(&args, &[]);
        assert_eq!(exit, 0, "{doc}\n{}", text(&out));
        let notes = doc["notes"].to_string();
        assert!(
            notes.contains("data.terraform_remote_state.other reads a \\\"local\\\" backend"),
            "{notes}"
        );
    }
}
