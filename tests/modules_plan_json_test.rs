//! Plan output over a module tree (design 0002, track T7) against OpenTofu 1.11.5: the plan of
//! `tests/fixtures/modules/plan/v2` over the state `v1` applied, as `oxid plan` prints it and as
//! `oxid show --json` writes it, compared with what `tofu plan` and `tofu show -json` gave for the
//! same two steps (committed as `tofu-plan.txt` and `tofu-plan.json`, ids written `ID`). The
//! fixture has nested `count` and `for_each` modules, `moved` and `removed` blocks,
//! `replace_triggered_by` (also with a forced replacement), a move to an address not configured,
//! attributes padded to hidden names, outputs removed and unknown, a data source read during
//! apply and every reason OpenTofu gives for a delete. Runs the real hashicorp/null and local
//! providers (downloaded on first use, so it needs network access) with modules allowed by
//! `OXID_TEST_FAULT=allow-modules:load`.

use std::path::Path;
use std::process::{Command, Output, Stdio};

const FIXTURE: &str = "tests/fixtures/modules/plan";

fn oxid(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env("OXID_TEST_FAULT", "allow-modules:load")
        .env_remove("OXID_DATABASE_URL")
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

#[track_caller]
fn ok(o: Output) -> String {
    let t = format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    assert!(o.status.success(), "command failed ({}):\n{t}", o.status);
    String::from_utf8_lossy(&o.stdout).into_owned()
}

fn copy_dir(from: &Path, to: &Path) {
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let t = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            std::fs::create_dir_all(&t).unwrap();
            copy_dir(&e.path(), &t);
        } else {
            std::fs::copy(e.path(), t).unwrap();
        }
    }
}

/// `s` with every id the providers make (runs of 8 or more digits, UUIDs) written `ID`.
fn ids(s: &str) -> String {
    let b = s.as_bytes();
    let uuid = |i: usize| {
        b.len() >= i + 36
            && b[i..i + 36].iter().enumerate().all(|(j, c)| match j {
                8 | 13 | 18 | 23 => *c == b'-',
                _ => c.is_ascii_hexdigit(),
            })
    };
    let (mut out, mut i) = (String::new(), 0);
    while i < b.len() {
        let digits = b[i..].iter().take_while(|c| c.is_ascii_digit()).count();
        if uuid(i) {
            out.push_str("ID");
            i += 36;
        } else if digits >= 8 {
            out.push_str("ID");
            i += digits;
        } else {
            let c = s[i..].chars().next().unwrap();
            out.push(c);
            i += c.len_utf8();
        }
    }
    out
}

/// The actions a plan lists, from `will perform the following actions` to the `Plan:` line,
/// with OpenTofu's name for itself as oxid writes it.
fn actions(plan: &str) -> String {
    let start = plan.find("will perform the following actions").unwrap();
    let end = plan[start..].find("\nPlan: ").unwrap() + start;
    ids(&plan[start..end])
        .replace("the OpenTofu state", "the state")
        .trim_end()
        .to_string()
}

/// Plan JSON without what differs by design: versions and the time, the provider registry's
/// host, `relevant_attributes` (OpenTofu's), `applyable` and `complete` (oxid's, as Terraform
/// writes them), and the `depends_on` of objects in `prior_state` (oxid keeps no dependencies
/// in state).
fn comparable(json: &str) -> serde_json::Value {
    fn walk(v: &mut serde_json::Value) {
        match v {
            serde_json::Value::Object(m) => {
                for k in ["timestamp", "terraform_version", "applyable", "complete"] {
                    m.remove(k);
                }
                m.values_mut().for_each(walk);
            }
            serde_json::Value::Array(a) => a.iter_mut().for_each(walk),
            serde_json::Value::String(s) => {
                *s = s.replace("registry.opentofu.org/", "registry.terraform.io/")
            }
            _ => {}
        }
    }
    fn no_depends_on(v: &mut serde_json::Value) {
        if let Some(rs) = v.get_mut("resources").and_then(|r| r.as_array_mut()) {
            rs.iter_mut()
                .filter_map(|r| r.as_object_mut())
                .for_each(|r| drop(r.remove("depends_on")));
        }
        if let Some(cs) = v.get_mut("child_modules").and_then(|c| c.as_array_mut()) {
            cs.iter_mut().for_each(no_depends_on);
        }
    }
    let mut v: serde_json::Value = serde_json::from_str(&ids(json)).unwrap();
    v.as_object_mut().unwrap().remove("relevant_attributes");
    walk(&mut v);
    if let Some(root) = v.pointer_mut("/prior_state/values/root_module") {
        no_depends_on(root);
    }
    v
}

/// The first line where two pretty-printed values differ, with some context.
#[track_caller]
fn assert_same(what: &str, expected: &str, actual: &str) {
    if expected == actual {
        return;
    }
    let (e, a): (Vec<_>, Vec<_>) = (expected.lines().collect(), actual.lines().collect());
    let at = e.iter().zip(&a).take_while(|(x, y)| x == y).count();
    let from = at.saturating_sub(8);
    panic!(
        "{what} differs from OpenTofu's at line {}:\n--- tofu\n{}\n--- oxid\n{}",
        at + 1,
        e[from..(at + 8).min(e.len())].join("\n"),
        a[from..(at + 8).min(a.len())].join("\n"),
    );
}

#[test]
fn test_module_plan_matches_tofu() {
    let fixture = Path::new(FIXTURE);
    let dir = tempfile::tempdir().unwrap();
    copy_dir(&fixture.join("v1"), dir.path());
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    std::fs::remove_dir_all(dir.path().join("modules")).unwrap();
    copy_dir(&fixture.join("v2"), dir.path());
    ok(oxid(dir.path(), &["init"]));

    let plan = ok(oxid(dir.path(), &["plan", "-out", "p"]));
    let expected = std::fs::read_to_string(fixture.join("tofu-plan.txt")).unwrap();
    assert_same("the plan", &actions(&expected), &actions(&plan));
    assert!(
        plan.contains("Plan: 2 to add, 2 to change, 8 to destroy, 1 to forget."),
        "{plan}"
    );

    let json = ok(oxid(dir.path(), &["show", "--json", "p"]));
    let expected = std::fs::read_to_string(fixture.join("tofu-plan.json")).unwrap();
    let pretty = |v: serde_json::Value| serde_json::to_string_pretty(&v).unwrap();
    assert_same(
        "the plan JSON",
        &pretty(comparable(&expected)),
        &pretty(comparable(&json)),
    );
}

/// An output that fails to evaluate after apply reports only its error, as OpenTofu does:
/// no "Apply complete!" before it.
#[test]
fn test_failing_output_has_no_apply_summary() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("main.tf"),
        "resource \"null_resource\" \"a\" {}\n\
         output \"o\" { value = element([], length(null_resource.a.id)) }\n",
    )
    .unwrap();
    ok(oxid(dir.path(), &["init"]));
    let o = oxid(dir.path(), &["apply", "-auto-approve"]);
    let out = format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    assert!(!o.status.success(), "{out}");
    assert!(out.contains("output \"o\""), "{out}");
    assert!(!out.contains("Apply complete!"), "{out}");
}

/// The `Changes to Outputs` section of a plan, up to its blank line.
fn output_changes(plan: &str) -> String {
    let start = plan.find("Changes to Outputs:").unwrap();
    let end = plan[start..].find("\n\n").map_or(plan.len(), |e| e + start);
    ids(&plan[start..end])
}

/// `tests/fixtures/modules/plan/refs`, a fresh plan: `configuration` with every form of
/// reference OpenTofu lists (`references`), constants and function calls, data source
/// `depends_on`, variable types (`any` without one), root providers named only by
/// `required_providers` and inherited by a module, null and `jsonencode({})` outputs, against
/// `tofu show -json` and `tofu plan`.
#[test]
fn test_configuration_references_match_tofu() {
    let fixture = Path::new(FIXTURE).join("refs");
    let dir = tempfile::tempdir().unwrap();
    copy_dir(&fixture, dir.path());
    for f in ["tofu-plan.txt", "tofu-plan.json"] {
        std::fs::remove_file(dir.path().join(f)).unwrap();
    }
    ok(oxid(dir.path(), &["init"]));
    let plan = ok(oxid(dir.path(), &["plan", "-out", "p"]));
    let expected = std::fs::read_to_string(fixture.join("tofu-plan.txt")).unwrap();
    assert_same("the plan", &actions(&expected), &actions(&plan));
    assert_same(
        "the output changes",
        &output_changes(&expected),
        &output_changes(&plan),
    );
    let json = ok(oxid(dir.path(), &["show", "--json", "p"]));
    let expected = std::fs::read_to_string(fixture.join("tofu-plan.json")).unwrap();
    let pretty = |v: serde_json::Value| serde_json::to_string_pretty(&v).unwrap();
    assert_same(
        "the plan JSON",
        &pretty(comparable(&expected)),
        &pretty(comparable(&json)),
    );
}
