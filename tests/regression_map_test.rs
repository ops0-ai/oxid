//! The regression map (design 0010, M0.1): `tests/fixtures/regressions.csv` names, for every
//! fix in the 0.10.0 to 0.11.3 changelogs, the test that guards it.
//!
//! Columns: `version` (a `## vX.Y.Z` section of CHANGELOG.md), `line` (the fix's bullet, counted
//! from that heading, so a new section above does not move it), `issue` (`#N`, several separated
//! by spaces, or `-`), `test` (`path::name`: a Rust test function in that exact file, or a step
//! `name:` of a workflow file for a guard that only CI can run).

use std::collections::BTreeSet;
use std::path::Path;

const VERSIONS: [&str; 5] = ["0.10.0", "0.11.0", "0.11.1", "0.11.2", "0.11.3"];

/// The fixes no test here can guard yet (their row's test is `-`), and what one needs. A row
/// leaves this list only for a test.
const UNGUARDED: [(&str, usize, &str); 7] = [
    (
        "0.11.1",
        26,
        "a GCP IAM credentials endpoint a test can point at (src/cloud_auth/gcp.rs)",
    ),
    (
        "0.11.1",
        50,
        "a fault point between a plan file's encryption check and its read (src/main.rs)",
    ),
    (
        "0.11.2",
        56,
        "an exporter stall on a loaded host, which no test reproduces",
    ),
    (
        "0.11.2",
        67,
        "a selftest of the release notes' previous-tag step (release.yml)",
    ),
    (
        "0.11.2",
        68,
        "a CI step comparing the Action's plan-sha256 of two plans (ci.yml)",
    ),
    (
        "0.11.2",
        93,
        "a scaled provider connect timeout (src/provider/transport.rs, 60 s fixed)",
    ),
    (
        "0.11.2",
        144,
        "a PostgreSQL 12 server in CI, or a unit test of the version gate",
    ),
];

struct Row {
    at: usize,
    version: String,
    line: usize,
    issue: String,
    test: String,
}

fn rows() -> Vec<Row> {
    let text = std::fs::read_to_string(root().join("tests/fixtures/regressions.csv")).unwrap();
    let mut lines = text.lines().enumerate();
    assert_eq!(
        lines.next().map(|(_, l)| l),
        Some("version,line,issue,test")
    );
    lines
        .filter(|(_, l)| !l.trim().is_empty())
        .map(|(i, l)| {
            let f: Vec<&str> = l.split(',').collect();
            assert_eq!(f.len(), 4, "regressions.csv:{}: four fields: {l}", i + 1);
            Row {
                at: i + 1,
                version: f[0].to_string(),
                line: f[1]
                    .parse()
                    .unwrap_or_else(|_| panic!("regressions.csv:{}: line {:?}", i + 1, f[1])),
                issue: f[2].to_string(),
                test: f[3].to_string(),
            }
        })
        .collect()
}

fn root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

/// Why `test` does not name a guard, or None when it does.
fn missing_guard(test: &str) -> Option<String> {
    let Some((path, name)) = test.split_once("::") else {
        return Some("not path::name".into());
    };
    let allowed = ["tests/", "src/", ".github/workflows/"];
    if path.contains("..") || !allowed.iter().any(|p| path.starts_with(p)) {
        return Some("outside tests/, src/ and .github/workflows/".into());
    }
    let Ok(source) = std::fs::read_to_string(root().join(path)) else {
        return Some(format!("no file {path}"));
    };
    if path.ends_with(".yml") {
        let step = format!("name: {name}");
        return (!source
            .lines()
            .any(|l| l.trim().trim_start_matches("- ") == step))
        .then(|| format!("no step `{step}` in {path}"));
    }
    if !path.ends_with(".rs") {
        return Some("neither .rs nor .yml".into());
    }
    let def = regex::Regex::new(&format!(r"\bfn\s+{}\s*[(<]", regex::escape(name))).unwrap();
    let Some(found) = def.find(&source) else {
        return Some(format!("no fn {name} in {path}"));
    };
    // A test itself, or a scenario a macro turns into tests (it is named again where called).
    // The lines above the one the definition starts on.
    let line_start = source[..found.start()].rfind('\n').map_or(0, |i| i + 1);
    let before: Vec<&str> = source[..line_start].lines().rev().collect();
    let attributed = before
        .iter()
        .map(|l| l.trim())
        .take_while(|l| l.starts_with("#[") || l.starts_with("//") || l.is_empty())
        .any(|l| l.starts_with("#[") && l.contains("test"));
    let word = regex::Regex::new(&format!(r"\b{}\b", regex::escape(name))).unwrap();
    (!attributed && word.find_iter(&source).count() < 2)
        .then(|| format!("fn {name} in {path} is neither a test nor used by one"))
}

#[test]
fn every_row_names_a_test_that_exists() {
    let rows = rows();
    assert!(!rows.is_empty());
    let bad: Vec<String> = rows
        .iter()
        .filter(|r| !unguarded(r))
        .filter_map(|r| {
            missing_guard(&r.test).map(|why| format!("row {}: {} ({why})", r.at, r.test))
        })
        .collect();
    assert!(bad.is_empty(), "rows without a guard:\n{}", bad.join("\n"));
}

fn unguarded(r: &Row) -> bool {
    UNGUARDED
        .iter()
        .any(|(v, line, _)| *v == r.version && *line == r.line)
}

#[test]
fn the_unguarded_rows_are_the_listed_ones() {
    let rows = rows();
    for r in &rows {
        assert_eq!(r.test == "-", unguarded(r), "row {}: {}", r.at, r.test);
    }
    for (v, line, need) in UNGUARDED {
        assert!(
            rows.iter().any(|r| r.version == v && r.line == line),
            "{v} line {line} ({need}) has no row"
        );
    }
}

#[test]
fn every_row_points_at_a_bullet_of_its_changelog_section() {
    let changelog = std::fs::read_to_string(root().join("CHANGELOG.md")).unwrap();
    let lines: Vec<&str> = changelog.lines().collect();
    let mut bad = Vec::new();
    for r in rows() {
        if !VERSIONS.contains(&r.version.as_str()) {
            bad.push(format!("row {}: version {} not mapped", r.at, r.version));
            continue;
        }
        let heading = format!("## v{} ", r.version);
        let Some(h) = lines.iter().position(|l| l.starts_with(&heading)) else {
            bad.push(format!("row {}: no {heading}in CHANGELOG.md", r.at));
            continue;
        };
        let next = lines[h + 1..]
            .iter()
            .position(|l| l.starts_with("## v"))
            .map_or(lines.len(), |n| h + 1 + n);
        let at = h + r.line;
        if r.line == 0 || at >= next || !lines[at].starts_with("- ") {
            bad.push(format!(
                "row {}: line {} of v{} is not a bullet: {:?}",
                r.at,
                r.line,
                r.version,
                lines.get(at).unwrap_or(&"")
            ));
            continue;
        }
        // The issues named are the bullet's own (it runs to the next bullet or heading).
        let end = lines[at + 1..next]
            .iter()
            .position(|l| l.starts_with("- ") || l.starts_with('#') || l.is_empty())
            .map_or(next, |n| at + 1 + n);
        let bullet = lines[at..end].join(" ");
        for issue in r.issue.split(' ').filter(|i| *i != "-") {
            let named = regex::Regex::new(&format!(r"{}\b", regex::escape(issue))).unwrap();
            if !issue.starts_with('#') || !named.is_match(&bullet) {
                bad.push(format!("row {}: {issue} is not in its bullet", r.at));
            }
        }
    }
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[test]
fn every_issue_a_fix_names_is_mapped() {
    // Each issue a guarded fix names has a test; an issue only unguarded rows name is listed.
    let rows = rows();
    let issues: BTreeSet<&str> = rows
        .iter()
        .filter(|r| !unguarded(r))
        .flat_map(|r| r.issue.split(' '))
        .filter(|i| *i != "-")
        .collect();
    for issue in issues {
        assert!(
            rows.iter()
                .any(|r| r.issue.split(' ').any(|i| i == issue) && missing_guard(&r.test).is_none()),
            "{issue} has no guarding test"
        );
    }
}

#[test]
fn a_renamed_or_missing_test_is_caught() {
    let here = "tests/regression_map_test.rs";
    assert!(missing_guard(&format!("{here}::a_renamed_or_missing_test_is_caught")).is_none());
    assert!(missing_guard(&format!("{here}::a_renamed_or_missing_test_was_caught")).is_some());
    // The name is looked for in that file only.
    assert!(missing_guard(
        "tests/regression_fixtures_test.rs::a_renamed_or_missing_test_is_caught"
    )
    .is_some());
    // A helper no test uses is not a guard.
    assert!(missing_guard(&format!("{here}::rows")).is_none());
    // (Its name is put together here, or this line would count as a use.)
    assert!(missing_guard(&format!("{here}::never_{}_helper", "called")).is_some());
    assert!(missing_guard("tests/nope_test.rs::x").is_some());
    assert!(missing_guard("../etc/passwd::x").is_some());
    assert!(missing_guard("MISSING").is_some());
}

#[allow(dead_code)]
fn never_called_helper() {}
