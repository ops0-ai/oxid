//! Design 0010 (11, M6.1), owned by track X: the capability matrix: every named test exists, and `docs/capability-matrix.md` matches the CSV.
//!
//! `tests/capabilities.csv`: `feature,area,status,reference,tests` (`tests` separated by `;`,
//! each `<file under tests/, no .rs>::<fn name>`, so a name is checked in its own file).
//! `OXID_BLESS=1` writes `docs/capability-matrix.md` from it.

use std::collections::BTreeSet;
use std::path::Path;

const ROOT: &str = env!("CARGO_MANIFEST_DIR");
const STATUSES: [&str; 4] = ["tested", "partial", "rejected", "untested"];

struct Row {
    feature: String,
    area: String,
    status: String,
    reference: String,
    tests: Vec<String>,
}

fn rows() -> Vec<Row> {
    let csv = std::fs::read_to_string(format!("{ROOT}/tests/capabilities.csv")).unwrap();
    let mut lines = csv.lines();
    assert_eq!(lines.next(), Some("feature,area,status,reference,tests"));
    lines
        .filter(|l| !l.trim().is_empty())
        .map(|l| {
            let f: Vec<&str> = l.split(',').collect();
            assert_eq!(f.len(), 5, "not 5 fields: {l}");
            Row {
                feature: f[0].to_string(),
                area: f[1].to_string(),
                status: f[2].to_string(),
                reference: f[3].to_string(),
                tests: f[4]
                    .split(';')
                    .filter(|t| !t.is_empty())
                    .map(String::from)
                    .collect(),
            }
        })
        .collect()
}

/// Every `<file>::<name>` of a `fn <name>` in `tests/<file>.rs` (`<file>` may hold `/`: a
/// module directory's file).
fn test_fns() -> BTreeSet<String> {
    fn walk(root: &Path, dir: &Path, re: &regex::Regex, out: &mut BTreeSet<String>) {
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(root, &path, re, out);
            } else if path.extension().is_some_and(|e| e == "rs") {
                let file = path.strip_prefix(root).unwrap().with_extension("");
                let file = file.to_string_lossy().replace('\\', "/");
                let text = std::fs::read_to_string(&path).unwrap();
                out.extend(
                    re.captures_iter(&text)
                        .map(|c| format!("{file}::{}", &c[1])),
                );
            }
        }
    }
    let re = regex::Regex::new(r"\bfn ([a-z0-9_]+)\s*[<(]").unwrap();
    let mut out = BTreeSet::new();
    let root = Path::new(ROOT).join("tests");
    walk(&root, &root, &re, &mut out);
    out
}

fn render(rows: &[Row]) -> String {
    let mut md = String::from(
        "# Capability matrix\n\n\
         Generated from `tests/capabilities.csv` by `tests/capability_matrix_test.rs` \
         (`OXID_BLESS=1 cargo test --test capability_matrix_test` writes it); do not edit by \
         hand. Status: `tested` (the named tests check it, against the reference OpenTofu \
         version where one is given), `partial`, `rejected` (refused by name, as the named \
         tests check) or `untested`.\n\n\
         | Feature | Area | Status | Reference | Tests |\n|---|---|---|---|---|\n",
    );
    for r in rows {
        let tests: Vec<String> = r.tests.iter().map(|t| format!("`{t}`")).collect();
        md.push_str(&format!(
            "| `{}` | {} | {} | {} | {} |\n",
            r.feature,
            r.area,
            r.status,
            r.reference,
            tests.join(", ")
        ));
    }
    md
}

#[test]
fn every_row_is_valid_and_names_existing_tests() {
    let fns = test_fns();
    let rows = rows();
    let mut seen = BTreeSet::new();
    for r in &rows {
        assert!(seen.insert(&r.feature), "{}: listed twice", r.feature);
        assert!(
            STATUSES.contains(&r.status.as_str()),
            "{}: status {}",
            r.feature,
            r.status
        );
        if r.status == "tested" {
            assert!(
                !r.tests.is_empty(),
                "{}: tested, but names no test",
                r.feature
            );
        }
        for t in &r.tests {
            assert!(
                fns.contains(t),
                "{}: no `fn` for {t} (`<file under tests/>::<name>`)",
                r.feature
            );
        }
    }
}

#[test]
fn the_document_matches_the_csv() {
    let path = format!("{ROOT}/docs/capability-matrix.md");
    let want = render(&rows());
    if std::env::var("OXID_BLESS").is_ok_and(|v| v == "1") {
        std::fs::write(&path, &want).unwrap();
    }
    let got = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(
        got == want,
        "docs/capability-matrix.md differs from tests/capabilities.csv: run with OXID_BLESS=1"
    );
}
