//! Design 0010 (9.3, M4.5), owned by track M: `oxid migration bulk` over a ten-workspace
//! inventory of local roots: every entry assessed, at most `-concurrency` at a time; a failing
//! canary stops all; a failure in the fifth (one at a time) stops the rest and the report names
//! what ran; agent mode refuses `bulk cutover`; a malformed inventory is refused.

use std::path::Path;
use std::process::{Command, Output};

use serde_json::Value;

const STATE: &str = r#"{"version":4,"terraform_version":"1.11.5","serial":1,"lineage":"LINEAGE","outputs":{},"resources":[]}"#;

/// Ten roots `w0`..`w9` under `base`, each a local state file; the `broken` entries name a
/// directory that is not there (the child fails). Returns the inventory path.
fn inventory(base: &Path, broken: &[usize]) -> std::path::PathBuf {
    let mut lines = Vec::new();
    for i in 0..10 {
        let dir = base.join(format!("w{i}"));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("main.tf"),
            "resource \"terraform_data\" \"a\" {}\n",
        )
        .unwrap();
        let lineage = format!("00000000-0000-4000-8000-00000000000{i}");
        std::fs::write(
            dir.join("terraform.tfstate"),
            STATE.replace("LINEAGE", &lineage),
        )
        .unwrap();
        lines.push(
            serde_json::json!({
                "name": format!("w{i}"),
                "dir": match broken.contains(&i) { true => base.join(format!("missing{i}")), false => dir },
                "workspace": "default",
            })
            .to_string(),
        );
    }
    let path = base.join("inventory.jsonl");
    std::fs::write(&path, lines.join("\n") + "\n").unwrap();
    path
}

fn bulk(base: &Path, args: &[&str], env: &[(&str, &str)]) -> (Output, Value) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(base)
        .args(["migration", "bulk"])
        .args(args)
        .arg("-json")
        .env("NO_COLOR", "1")
        .env("OXID_AGENT_DETECT", "0");
    for var in [
        "OXID_DATABASE_URL",
        "OXID_DATABASE_SCHEMA",
        "OXID_WORKSPACE",
        "TF_WORKSPACE",
    ] {
        cmd.env_remove(var);
    }
    for (k, v) in env {
        cmd.env(k, v);
    }
    let o = cmd.output().unwrap();
    let v = serde_json::from_slice(&o.stdout).unwrap_or(Value::Null);
    (o, v)
}

fn exits(v: &Value) -> Vec<Option<i64>> {
    v["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["exit"].as_i64())
        .collect()
}

#[test]
fn assess_every_entry_within_the_concurrency() {
    let base = tempfile::tempdir().unwrap();
    let inv = inventory(base.path(), &[]);
    let inv = inv.to_str().unwrap();
    let (o, v) = bulk(
        base.path(),
        &["assess", "-inventory", inv, "-concurrency", "2"],
        &[],
    );
    let exits = exits(&v);
    assert_eq!(exits.len(), 10, "{v}");
    assert!(exits.iter().all(|e| matches!(e, Some(0 | 2))), "{v}");
    assert!(matches!(o.status.code(), Some(0 | 2)));
    assert_eq!(v["stopped_after"], Value::Null);
    // Every child printed its own document.
    for e in v["entries"].as_array().unwrap() {
        assert!(e["document"].is_object(), "{e}");
    }
    // Never more than two at once, and the canary alone first.
    let span = |e: &Value| {
        let t = |k: &str| chrono::DateTime::parse_from_rfc3339(e[k].as_str().unwrap()).unwrap();
        (t("started_at"), t("finished_at"))
    };
    let spans: Vec<_> = v["entries"].as_array().unwrap().iter().map(span).collect();
    for (start, _) in &spans {
        let running = spans
            .iter()
            .filter(|(s, f)| s <= start && start < f)
            .count();
        assert!(running <= 2, "{running} at once: {v}");
    }
    assert!(
        spans[1..].iter().all(|(s, _)| *s >= spans[0].1),
        "canary first: {v}"
    );
}

#[test]
fn a_failing_canary_stops_all_and_a_later_failure_stops_the_rest() {
    let base = tempfile::tempdir().unwrap();
    let inv = inventory(base.path(), &[3, 4]);
    let inv = inv.to_str().unwrap();
    // Canary w3 fails: nothing else runs.
    let (o, v) = bulk(
        base.path(),
        &["assess", "-inventory", inv, "-canary", "w3"],
        &[],
    );
    assert_eq!(o.status.code(), Some(1), "{v}");
    assert_eq!(v["stopped_after"], "w3");
    let ran: Vec<_> = (v["entries"].as_array().unwrap().iter())
        .filter(|e| !e["exit"].is_null())
        .map(|e| e["name"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(ran, ["w3"], "{v}");
    // One at a time: w0..w3 run, w3 fails, w4..w9 never start.
    let (o, v) = bulk(
        base.path(),
        &["assess", "-inventory", inv, "-concurrency", "1"],
        &[],
    );
    assert_eq!(o.status.code(), Some(1), "{v}");
    assert_eq!(v["stopped_after"], "w3");
    let e = exits(&v);
    assert!(e[..3].iter().all(|e| matches!(e, Some(0 | 2))), "{v}");
    assert_eq!(e[3], Some(1), "{v}");
    assert!(e[4..].iter().all(Option::is_none), "{v}");
    assert!(v["entries"][3]["stderr"].as_str().is_some(), "{v}");
}

#[test]
fn agent_mode_refuses_bulk_cutover_and_a_bad_inventory_is_refused() {
    let base = tempfile::tempdir().unwrap();
    let inv = inventory(base.path(), &[]);
    let inv = inv.to_str().unwrap();
    let (o, v) = bulk(
        base.path(),
        &["cutover", "-inventory", inv],
        &[("OXID_AGENT_ID", "agent-1")],
    );
    assert_eq!(o.status.code(), Some(1));
    assert_eq!(v["error"]["code"], "approval_required", "{v}");
    // One workspace of one root listed twice (under two names) is refused.
    let dup = base.path().join("dup.jsonl");
    let dir = base.path().join("w0");
    std::fs::write(
        &dup,
        format!(
            "{}\n{}\n",
            serde_json::json!({ "name": "a", "dir": dir, "workspace": "default" }),
            serde_json::json!({ "name": "b", "dir": dir.join("."), "workspace": "default" }),
        ),
    )
    .unwrap();
    let (o, _) = bulk(
        base.path(),
        &["assess", "-inventory", dup.to_str().unwrap()],
        &[],
    );
    assert_eq!(o.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&o.stderr).contains("listed twice"));
    // A relative directory is the inventory file's, wherever bulk runs from.
    let rel = base.path().join("rel.jsonl");
    std::fs::write(
        &rel,
        "{\"name\":\"r\",\"dir\":\"w1\",\"workspace\":\"default\"}\n",
    )
    .unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    let (o, v) = bulk(
        elsewhere.path(),
        &["assess", "-inventory", rel.to_str().unwrap()],
        &[],
    );
    assert_eq!(o.status.code(), Some(0), "{v}");
    let bad = base.path().join("bad.jsonl");
    std::fs::write(&bad, "{\"name\":\"x\"}\n").unwrap();
    let (o, _) = bulk(
        base.path(),
        &["assess", "-inventory", bad.to_str().unwrap()],
        &[],
    );
    assert_eq!(o.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&o.stderr).contains("line 1"));
}
