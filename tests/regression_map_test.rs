//! The regression map (design 0010, M0.1): every bullet of the 0.10.0 to 0.11.3 changelogs is
//! either a fix in `tests/fixtures/regressions.csv`, which names the test that guards it, or in
//! `tests/fixtures/regressions-not-fixes.csv` with the reason it is not a fix.
//!
//! Both files identify a bullet by `version` (a `## vX.Y.Z` section of CHANGELOG.md) and `sha`
//! (the first 8 hex digits of the SHA-256 of the bullet's lines, each trimmed, joined by one
//! space); `line` (counted from the section's heading) is a hint for people. regressions.csv
//! then has `issue` (`#N`, several separated by spaces, or `-`) and `test` (`path::name`: a Rust
//! test function in that exact file, or a step `name:` of a workflow file for a guard only CI
//! can run); regressions-not-fixes.csv has `reason`.

use regex::Regex;
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::LazyLock;

const VERSIONS: [&str; 5] = ["0.10.0", "0.11.0", "0.11.1", "0.11.2", "0.11.3"];

/// The fixes no test here can guard yet (their row's test is `-`), and what one needs. A row
/// leaves this list only for a test.
const UNGUARDED: [(&str, usize, &str); 6] = [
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
];

static FN_DEF: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\bfn\s+([A-Za-z_][A-Za-z0-9_]*)\s*[(<]").unwrap());
static IDENT: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"[A-Za-z_][A-Za-z0-9_]*").unwrap());
static ISSUE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"#[0-9]+\b").unwrap());

struct Row {
    file: &'static str,
    at: usize,
    version: String,
    line: usize,
    sha: String,
    /// regressions.csv: issue and test; regressions-not-fixes.csv: the reason.
    rest: Vec<String>,
}

impl Row {
    fn issue(&self) -> &str {
        &self.rest[0]
    }
    fn test(&self) -> &str {
        &self.rest[1]
    }
}

fn root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

fn read(file: &'static str, header: &str, fields: usize) -> Vec<Row> {
    let text = std::fs::read_to_string(root().join("tests/fixtures").join(file)).unwrap();
    let mut lines = text.lines().enumerate();
    assert_eq!(lines.next().map(|(_, l)| l), Some(header), "{file}");
    lines
        .filter(|(_, l)| !l.trim().is_empty())
        .map(|(i, l)| {
            // The last field (a reason) may hold commas.
            let f: Vec<&str> = l.splitn(fields, ',').collect();
            assert_eq!(f.len(), fields, "{file}:{}: {fields} fields: {l}", i + 1);
            Row {
                file,
                at: i + 1,
                version: f[0].to_string(),
                line: f[1]
                    .parse()
                    .unwrap_or_else(|_| panic!("{file}:{}: line {:?}", i + 1, f[1])),
                sha: f[2].to_string(),
                rest: f[3..].iter().map(|s| s.to_string()).collect(),
            }
        })
        .collect()
}

fn fixes() -> Vec<Row> {
    read("regressions.csv", "version,line,sha,issue,test", 5)
}

fn not_fixes() -> Vec<Row> {
    read("regressions-not-fixes.csv", "version,line,sha,reason", 4)
}

struct Bullet {
    line: usize,
    sha: String,
    text: String,
}

/// The bullets of each mapped section: a bullet runs from its `- ` line to the next bullet,
/// heading or blank line.
fn bullets() -> HashMap<&'static str, Vec<Bullet>> {
    let changelog = std::fs::read_to_string(root().join("CHANGELOG.md")).unwrap();
    let lines: Vec<&str> = changelog.lines().collect();
    let ends = |l: &&str| l.starts_with("- ") || l.starts_with('#') || l.is_empty();
    VERSIONS
        .iter()
        .map(|v| {
            let heading = format!("## v{v} ");
            let h = lines
                .iter()
                .position(|l| l.starts_with(&heading))
                .unwrap_or_else(|| panic!("no {heading}in CHANGELOG.md"));
            let next = lines[h + 1..]
                .iter()
                .position(|l| l.starts_with("## v"))
                .map_or(lines.len(), |n| h + 1 + n);
            let found = (h + 1..next)
                .filter(|&i| lines[i].starts_with("- "))
                .map(|at| {
                    let end = lines[at + 1..next]
                        .iter()
                        .position(ends)
                        .map_or(next, |n| at + 1 + n);
                    let text: Vec<&str> = lines[at..end].iter().map(|l| l.trim()).collect();
                    let text = text.join(" ");
                    let sha = hex::encode(Sha256::digest(text.as_bytes()))[..8].to_string();
                    Bullet {
                        line: at - h,
                        sha,
                        text,
                    }
                })
                .collect();
            (*v, found)
        })
        .collect()
}

/// A Rust source with its `//` comments blanked (lines kept), so a name in a comment is not a
/// definition or a use. A `//` inside a string (an odd count of `"` before it) is kept.
fn code_of(source: &str) -> String {
    source
        .lines()
        .map(|l| {
            let mut from = 0;
            while let Some(i) = l[from..].find("//").map(|i| from + i) {
                if l[..i].matches('"').count() % 2 == 0 {
                    return &l[..i];
                }
                from = i + 2;
            }
            l
        })
        .collect::<Vec<_>>()
        .join("\n")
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
    let code = code_of(&source);
    let Some(found) = FN_DEF
        .captures_iter(&code)
        .find(|c| &c[1] == name)
        .and_then(|c| c.get(0))
    else {
        return Some(format!("no fn {name} in {path}"));
    };
    // A test itself, or a scenario a macro turns into tests (it is named again where called).
    let line_start = code[..found.start()].rfind('\n').map_or(0, |i| i + 1);
    let attributed = code[..line_start]
        .lines()
        .rev()
        .map(str::trim)
        .take_while(|l| l.starts_with("#[") || l.is_empty())
        .any(|l| l.starts_with("#[") && l.contains("test"));
    let uses = IDENT
        .find_iter(&code)
        .filter(|m| m.as_str() == name)
        .count();
    (!attributed && uses < 2)
        .then(|| format!("fn {name} in {path} is neither a test nor used by one"))
}

fn unguarded(r: &Row) -> bool {
    UNGUARDED
        .iter()
        .any(|(v, line, _)| *v == r.version && *line == r.line)
}

#[test]
fn every_row_names_a_test_that_exists() {
    let rows = fixes();
    assert!(!rows.is_empty());
    let bad: Vec<String> = rows
        .iter()
        .filter(|r| !unguarded(r))
        .filter_map(|r| {
            missing_guard(r.test()).map(|why| format!("row {}: {} ({why})", r.at, r.test()))
        })
        .collect();
    assert!(bad.is_empty(), "rows without a guard:\n{}", bad.join("\n"));
}

#[test]
fn the_unguarded_rows_are_the_listed_ones() {
    let rows = fixes();
    for r in &rows {
        assert_eq!(r.test() == "-", unguarded(r), "row {}: {}", r.at, r.test());
    }
    for (v, line, need) in UNGUARDED {
        assert!(
            rows.iter().any(|r| r.version == v && r.line == line),
            "{v} line {line} ({need}) has no row"
        );
    }
}

#[test]
fn every_row_is_a_bullet_of_its_section() {
    let bullets = bullets();
    let mut bad = Vec::new();
    for r in fixes().iter().chain(not_fixes().iter()) {
        let Some(section) = bullets.get(r.version.as_str()) else {
            bad.push(format!(
                "{}:{}: version {} not mapped",
                r.file, r.at, r.version
            ));
            continue;
        };
        let Some(b) = section.iter().find(|b| b.sha == r.sha) else {
            let now = section.iter().find(|b| b.line == r.line).map(|b| &b.sha);
            bad.push(format!(
                "{}:{}: no bullet of v{} has sha {} (line {} has {:?}: edited?)",
                r.file, r.at, r.version, r.sha, r.line, now
            ));
            continue;
        };
        if r.file == "regressions.csv" {
            for issue in r.issue().split(' ').filter(|i| *i != "-") {
                if !ISSUE.find_iter(&b.text).any(|m| m.as_str() == issue) {
                    bad.push(format!("{}:{}: {issue} is not in its bullet", r.file, r.at));
                }
            }
        }
    }
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[test]
fn every_bullet_is_a_fix_or_has_a_reason() {
    let (fixes, not_fixes) = (fixes(), not_fixes());
    let mut bad = Vec::new();
    for (version, section) in bullets() {
        for b in section {
            let is = |rows: &[Row]| rows.iter().any(|r| r.version == version && r.sha == b.sha);
            match (is(&fixes), is(&not_fixes)) {
                (true, true) => bad.push(format!("v{version} line {} is in both files", b.line)),
                (false, false) => bad.push(format!(
                    "v{version} line {} (sha {}) is in neither file: {:.80}",
                    b.line, b.sha, b.text
                )),
                _ => {}
            }
        }
    }
    for r in &not_fixes {
        if r.rest[0].trim().is_empty() {
            bad.push(format!("{}:{}: no reason", r.file, r.at));
        }
    }
    assert!(bad.is_empty(), "{}", bad.join("\n"));
}

#[test]
fn every_issue_a_fix_names_is_mapped() {
    // Each issue a guarded fix names has a test; an issue only unguarded rows name is listed.
    let rows = fixes();
    let issues: BTreeSet<&str> = rows
        .iter()
        .filter(|r| !unguarded(r))
        .flat_map(|r| r.issue().split(' '))
        .filter(|i| *i != "-")
        .collect();
    for issue in issues {
        assert!(
            rows.iter()
                .any(|r| r.issue().split(' ').any(|i| i == issue)
                    && missing_guard(r.test()).is_none()),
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
    // A helper no test uses is not a guard; nor is one only a comment names:
    // commented_helper()
    assert!(missing_guard(&format!("{here}::read")).is_none());
    // (Their names are put together here, or these lines would count as uses.)
    assert!(missing_guard(&format!("{here}::never_{}_helper", "called")).is_some());
    assert!(missing_guard(&format!("{here}::{}_helper", "commented")).is_some());
    // fn in_a_comment_only() {}
    assert!(missing_guard(&format!("{here}::in_a_{}_only", "comment")).is_some());
    assert!(missing_guard("tests/nope_test.rs::x").is_some());
    assert!(missing_guard("../etc/passwd::x").is_some());
    assert!(missing_guard("MISSING").is_some());
    assert_eq!(
        code_of("let u = \"http://x\"; // y"),
        "let u = \"http://x\"; "
    );
}

#[allow(dead_code)]
fn never_called_helper() {}

#[allow(dead_code)]
fn commented_helper() {}
