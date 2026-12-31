//! Design 0010 (8.2), owned by track V: the plan normalizer's golden files.
//!
//! `tests/fixtures/verify/normalize/<profile>/<rule>/`: oxid's and the reference's plan JSON that
//! differ only in what the rule makes canonical, and `expected.json`, the normalized plan both
//! must give. `normalize/seeded/<kind>/`: one difference of each kind, and `expected.json`, the
//! differences the comparison must keep. `VERIFY_BLESS=1` rewrites the expected files.

use std::path::{Path, PathBuf};

use oxid::migration::verify::diff;
use oxid::migration::verify::normalize::{self, Normalized, Profile, SetPaths};
use serde_json::Value;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/verify/normalize")
}

fn read(path: &Path) -> Value {
    let bytes = std::fs::read(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    serde_json::from_slice(&bytes).unwrap()
}

fn dirs(path: &Path) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = std::fs::read_dir(path)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.is_dir())
        .collect();
    out.sort();
    out
}

fn sets(dir: &Path) -> SetPaths {
    let p = dir.join("schemas.json");
    match p.exists() {
        true => normalize::set_paths(&read(&p)),
        false => SetPaths::new(),
    }
}

fn both(dir: &Path, profile: Profile) -> (Normalized, Normalized) {
    let s = sets(dir);
    (
        normalize::normalize(&read(&dir.join("oxid.json")), profile, &s),
        normalize::normalize(&read(&dir.join("ref.json")), profile, &s),
    )
}

/// `got` equals `dir/expected.json` (written when blessing).
fn golden(dir: &Path, got: Value) {
    let path = dir.join("expected.json");
    if std::env::var_os("VERIFY_BLESS").is_some() {
        let text = serde_json::to_string_pretty(&got).unwrap() + "\n";
        std::fs::write(&path, text).unwrap();
    }
    assert_eq!(got, read(&path), "{}", dir.display());
}

#[test]
fn each_rule_makes_both_plans_the_same() {
    let rules = dirs(&root().join("1.11"));
    assert!(rules.len() >= 5, "a golden directory per rule");
    for dir in rules {
        for profile in [Profile::V1_11, Profile::V1_12] {
            let (o, r) = both(&dir, profile);
            let (ov, rv) = (
                serde_json::to_value(&o).unwrap(),
                serde_json::to_value(&r).unwrap(),
            );
            assert_eq!(ov, rv, "{}: the two plans normalize alike", dir.display());
            assert!(diff::compare(&o, &r)
                .addresses
                .iter()
                .all(|a| a.paths.is_empty()));
            golden(&dir, ov);
        }
    }
}

#[test]
fn recorded_fields_are_kept_aside() {
    let (o, r) = both(&root().join("1.11/recorded_fields"), Profile::V1_11);
    assert_eq!(o.recorded.terraform_version.as_deref(), Some("0.11.4"));
    assert_eq!(r.recorded.terraform_version.as_deref(), Some("1.11.5"));
    assert_eq!(
        r.recorded.timestamp.as_deref(),
        Some("2026-12-29T10:00:00Z")
    );
}

#[test]
fn set_elements_are_sorted_from_the_schema() {
    let dir = root().join("1.11/set_order");
    let s = sets(&dir);
    assert_eq!(
        s["managed.fake_thing"],
        vec![
            vec!["tags".to_string()],
            vec!["rule".to_string()],
            vec!["rule".to_string(), "*".into(), "cidrs".into()],
        ]
    );
    // Without the schema the order is kept, and differs.
    let o = normalize::normalize(
        &read(&dir.join("oxid.json")),
        Profile::V1_11,
        &SetPaths::new(),
    );
    let r = normalize::normalize(
        &read(&dir.join("ref.json")),
        Profile::V1_11,
        &SetPaths::new(),
    );
    assert_ne!(
        serde_json::to_value(o).unwrap(),
        serde_json::to_value(r).unwrap()
    );
}

/// Each seeded difference (action, attribute value, replace reason, unknown path, sensitive
/// path, output, schema version) survives normalization and is reported.
#[test]
fn each_seeded_difference_survives() {
    let kinds = dirs(&root().join("seeded"));
    let names: Vec<String> = (kinds.iter())
        .map(|d| d.file_name().unwrap().to_string_lossy().to_string())
        .collect();
    for kind in [
        "action",
        "attribute_value",
        "replace_reason",
        "unknown_path",
        "sensitive_path",
        "output",
        "schema_version",
    ] {
        assert!(names.contains(&kind.to_string()), "seeded/{kind}");
    }
    for dir in kinds {
        let (o, r) = both(&dir, Profile::V1_11);
        let c = diff::compare(&o, &r);
        let mut found = Vec::new();
        for a in &c.addresses {
            if a.status != diff::Status::Equal {
                found.push(serde_json::json!({"address": a.address, "status": a.status,
                    "actions": a.actions, "destructive": a.destructive,
                    "paths": a.paths.iter().map(|p| serde_json::json!({"what": p.what,
                        "path": p.path, "oxid": p.oxid, "reference": p.reference})).collect::<Vec<_>>()}));
            }
        }
        for o in &c.outputs {
            if o.status != diff::Status::Equal {
                found.push(serde_json::json!({"output": o.name, "status": o.status,
                    "paths": o.paths.iter().map(|p| serde_json::json!({"what": p.what,
                        "path": p.path, "oxid": p.oxid, "reference": p.reference})).collect::<Vec<_>>()}));
            }
        }
        for v in &c.schema_versions {
            found.push(
                serde_json::json!({"schema_version": v.address, "oxid": v.oxid,
                "reference": v.reference}),
            );
        }
        assert!(
            !found.is_empty(),
            "{}: the difference survives",
            dir.display()
        );
        golden(&dir, Value::Array(found));
    }
}
