//! Design 0010 (11, M6.4), owned by track X: every construct the parser accepts is tested or refused by name.
//!
//! The constructs: the names `src/hcl/parser.rs` matches in its top-level block, resource body,
//! lifecycle, module call and `terraform` block functions, and those of
//! `tests/fixtures/language/opentofu-1.11.5.txt` (OpenTofu 1.11.5's, by hand). Each must be a
//! `tested` or `rejected` row of `tests/capabilities.csv` naming a test (which
//! `capability_matrix_test` checks exists): none accepted and silently unimplemented.

use std::collections::{BTreeMap, BTreeSet};

const ROOT: &str = env!("CARGO_MANIFEST_DIR");

/// The parser's functions and the kind of the names their match arms take.
const FUNCTIONS: [(&str, &str); 5] = [
    ("parse_hcl_body", "block"),
    ("parse_resource_body", "meta"),
    ("parse_lifecycle_block", "lifecycle"),
    ("parse_module_block", "module"),
    ("parse_terraform_block", "terraform"),
];

/// Names those arms match that are no construct of their kind.
const NOT_CONSTRUCTS: [(&str, &str); 3] = [
    (
        "meta:ephemeral",
        "the kind of block being parsed, not an argument",
    ),
    ("module:_", "a reserved name, refused as a module argument"),
    (
        "module:locals",
        "a reserved name, refused as a module argument",
    ),
];

/// `kind:name` of each quoted name a match arm of `function` takes.
fn arms(source: &str, function: &str, kind: &str) -> BTreeSet<String> {
    let start = source
        .find(&format!("fn {function}("))
        .unwrap_or_else(|| panic!("no fn {function} in parser.rs"));
    let rest = &source[start + 1..];
    let end = regex::Regex::new(r"\n(pub(\(crate\))? )?fn ").unwrap();
    let body = &rest[..end.find(rest).map_or(rest.len(), |m| m.start())];
    let arm = regex::Regex::new(
        r#"(?m)^\s*(?:\w+ @ )?\(?((?:"[a-z_]+"\s*\|\s*)*"[a-z_]+")\)?\s*(?:if\b[^\n]*)?=>"#,
    )
    .unwrap();
    let name = regex::Regex::new(r#""([a-z_]+)""#).unwrap();
    arm.captures_iter(body)
        .flat_map(|c| {
            (name.captures_iter(&c[1]))
                .map(|n| format!("{kind}:{}", &n[1]))
                .collect::<Vec<_>>()
        })
        .collect()
}

#[test]
fn every_construct_is_tested_or_refused() {
    let parser = std::fs::read_to_string(format!("{ROOT}/src/hcl/parser.rs")).unwrap();
    let mut constructs: BTreeSet<String> = FUNCTIONS
        .iter()
        .flat_map(|(f, kind)| arms(&parser, f, kind))
        .collect();
    assert!(constructs.contains("block:resource") && constructs.contains("lifecycle:enabled"));
    let fixture = std::fs::read_to_string(format!(
        "{ROOT}/tests/fixtures/language/opentofu-1.11.5.txt"
    ))
    .unwrap();
    constructs.extend(
        (fixture.lines())
            .map(str::trim)
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
            .map(String::from),
    );
    for (name, _) in NOT_CONSTRUCTS {
        constructs.remove(name);
    }

    let csv = std::fs::read_to_string(format!("{ROOT}/tests/capabilities.csv")).unwrap();
    let rows: BTreeMap<&str, (&str, &str)> = (csv.lines().skip(1))
        .filter_map(|l| {
            let f: Vec<&str> = l.split(',').collect();
            (f.len() == 5).then(|| (f[0], (f[2], f[4])))
        })
        .collect();
    let unaudited: Vec<String> = constructs
        .iter()
        .filter(|c| {
            !rows.get(c.as_str()).is_some_and(|(status, tests)| {
                matches!(*status, "tested" | "rejected") && !tests.is_empty()
            })
        })
        .cloned()
        .collect();
    assert!(
        unaudited.is_empty(),
        "accepted or listed, but neither tested nor refused in tests/capabilities.csv: {unaudited:?}"
    );
}
