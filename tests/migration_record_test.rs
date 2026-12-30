//! Design 0010 (5.2, 5.3, 5.5), owned by track M: the record's states and edges over every pair,
//! invalidation, the older-runner window; and through the binary, that an `assessed` record
//! blocks nothing (a bare take-over ends it) while a record past it refuses a bare take-over,
//! adopt-lineage and workspace delete. SQLite, and PostgreSQL with `OXID_TEST_PG_URL`.

mod common;
#[path = "backend_import/harness.rs"]
mod harness;
#[path = "common/project.rs"]
mod project;
#[path = "common/roots.rs"]
mod roots;

use chrono::{Duration, TimeZone, Utc};
use oxid::migration::record::*;
use oxid::state::models::{MigrationRecordRow, RunnerSeen};

use harness::{config, text, tfstate};
use roots::*;

/// Design 0010, 5.2, written out again (not copied from the code).
const EDGES: &[(&str, &str)] = &[
    ("assessed", "snapshotted"),
    ("snapshotted", "shadow_verified"),
    ("shadow_verified", "shadow_verified"),
    ("shadow_verified", "source_frozen"),
    ("source_frozen", "shadow_verified"),
    ("source_frozen", "final_sync"),
    ("final_sync", "cutover_verified"),
    ("cutover_verified", "oxid_owned"),
    ("assessed", "aborted"),
    ("snapshotted", "aborted"),
    ("shadow_verified", "aborted"),
    ("source_frozen", "aborted"),
    ("final_sync", "aborted"),
    ("cutover_verified", "aborted"),
    ("oxid_owned", "source_written"),
    ("source_written", "oxid_owned"),
    ("oxid_owned", "hand_back_pending"),
    ("source_written", "hand_back_pending"),
    ("hand_back_pending", "oxid_owned"),
    ("hand_back_pending", "source_owned"),
    ("final_sync", "final_sync"),
    ("cutover_verified", "final_sync"),
    ("final_sync", "oxid_owned"),
    ("oxid_owned", "source_owned"),
    ("source_written", "source_owned"),
    ("oxid_owned", "retired"),
    ("source_written", "retired"),
];

#[test]
fn every_pair_of_states_follows_the_table() {
    for from in STATES {
        assert_eq!(MigrationState::parse(from.as_str()), Some(from));
        let json = serde_json::to_value(from).unwrap();
        assert_eq!(json, from.as_str());
        for to in STATES {
            let want = EDGES.contains(&(from.as_str(), to.as_str()));
            assert_eq!(allowed(from, to), want, "{from} -> {to}");
        }
    }
    assert_eq!(MigrationState::parse("in_orbit"), None);
    // Ended states are inactive and allow nothing out.
    for end in [
        MigrationState::Aborted,
        MigrationState::SourceOwned,
        MigrationState::Retired,
    ] {
        assert!(!end.active());
        assert!(STATES.iter().all(|to| !allowed(end, *to)));
        assert_eq!(end.restriction(), Restriction::Nothing);
    }
    assert_eq!(MigrationState::Assessed.restriction(), Restriction::Nothing);
    assert_eq!(
        MigrationState::HandBackPending.restriction(),
        Restriction::Writes
    );
    assert_eq!(
        MigrationState::SourceWritten.restriction(),
        Restriction::Writes
    );
    assert_eq!(
        MigrationState::FinalSync.restriction(),
        Restriction::TakeOverLineageDelete
    );
}

fn record(state: &str, last_event_at: &str, verify: Option<&str>) -> Record {
    Record::decode(MigrationRecordRow {
        id: "m".into(),
        workspace_id: "w".into(),
        state: state.into(),
        active: true,
        source_json: "{}".into(),
        attestation_json: None,
        verify_json: verify.map(String::from),
        last_event_run_id: None,
        last_event_at: last_event_at.into(),
        created_at: last_event_at.into(),
        updated_at: last_event_at.into(),
        state_changed_at: last_event_at.into(),
        version: 1,
    })
    .unwrap()
}

#[test]
fn a_newer_write_invalidates_the_states_before_the_cut_over_and_a_handback() {
    let at = "2026-12-01T10:00:00+00:00";
    let later = "2026-12-01T10:00:01+00:00";
    let earlier = "2026-12-01T09:59:59+00:00";
    let r = record("shadow_verified", at, None);
    assert!(r.invalidated(Some(("run", later, None))));
    assert!(!r.invalidated(Some(("run", earlier, None))));
    assert!(!r.invalidated(None));
    // Owned: an apply is the normal case, never an invalidation.
    for s in ["oxid_owned", "source_written"] {
        assert!(!record(s, at, None).invalidated(Some(("run", later, None))));
    }
    assert!(record("hand_back_pending", at, None).invalidated(Some(("run", later, None))));
    // The record's own runs do not: the id it stored, run by the holder it stored.
    let own = r#"{"final_sync_run":{"id":"sync-1","holder":"h1"},"take_over_run":{"id":"","holder":"h2"}}"#;
    let r = record("cutover_verified", at, Some(own));
    assert!(!r.invalidated(Some(("sync-1", later, Some("h1")))));
    assert!(r.invalidated(Some(("sync-1", later, Some("x")))));
    assert!(
        r.invalidated(Some(("apply-9", later, Some("h2")))),
        "no id: never own"
    );
    // A time that does not parse fails closed.
    assert!(record("snapshotted", "yesterday", None).invalidated(Some(("run", later, None))));
    // A state a newer oxid wrote is an error, not a guess.
    let mut row = record("assessed", at, None).row;
    row.state = "teleported".into();
    assert!(Record::decode(row).is_err());
}

#[test]
fn older_runners_and_their_window() {
    for (v, old) in [
        (Some("0.11.3"), true),
        (Some("0.10.0"), true),
        (Some("0.11.4"), false),
        (Some("0.11.4-dev"), false),
        (Some("0.11.4-rc.1"), false),
        (Some("v0.12.0"), false),
        (Some("1.0.0"), false),
        (Some("garbage"), true),
        (None, true),
    ] {
        assert_eq!(older_than_0114(v), old, "{v:?}");
    }
    let now = Utc.with_ymd_and_hms(2027, 1, 1, 0, 0, 0).unwrap();
    // Daily runs: 7 days.
    let daily: Vec<_> = (0..30).map(|d| now - Duration::days(d)).collect();
    assert_eq!(runner_window(&daily, now), Duration::days(7));
    // Fortnightly: twice the longest gap.
    let fortnightly: Vec<_> = (0..5).map(|n| now - Duration::days(14 * n)).collect();
    assert_eq!(runner_window(&fortnightly, now), Duration::days(28));
    // Never more than 180 days; gaps older than 90 days are not counted.
    let sparse = [now, now - Duration::days(89)];
    assert_eq!(runner_window(&sparse, now), Duration::days(178));
    let ancient = [now, now - Duration::days(400)];
    assert_eq!(runner_window(&ancient, now), Duration::days(7));
    let seen = |v: &str, days_ago: i64| RunnerSeen {
        oxid_version: Some(v.into()),
        hostname: Some("ci-runner-7".into()),
        holder: None,
        last_started_at: (now - Duration::days(days_ago)).to_rfc3339(),
        runs: 3,
    };
    let runners = [seen("0.11.3", 3), seen("0.11.3", 9), seen("0.11.4", 0)];
    let old = old_runners(&runners, Duration::days(7), now);
    assert_eq!(old.len(), 1);
    assert_eq!(old[0].1, now + Duration::days(4));
}

#[test]
fn a_partial_configuration_keeps_where_never_a_credential() {
    let given: oxid::state::backends::Settings = serde_json::from_value(serde_json::json!({
        "bucket": "b", "key": "k.tfstate", "region": "eu-central-1",
        "access_key": "AKIA", "secret_key": "s", "token": "t", "profile": "p",
        "conn_str": "postgres://u:pw@db/x", "password": "pw",
        "address": "https://user:pw@state.example/s?token=t#f",
        "endpoints": { "s3": "https://u:p@minio:9000/?sig=1" },
    }))
    .unwrap();
    let kept = serde_json::to_string(&kept("s3", &given)).unwrap();
    for secret in [
        "AKIA", "\"s\"", "\"t\"", "pw", "token", "sig", "user", "conn_str", "profile",
    ] {
        assert!(!kept.contains(secret), "{secret} in {kept}");
    }
    for k in ["\"bucket\":\"b\"", "k.tfstate", "minio:9000"] {
        assert!(kept.contains(k), "{k} not in {kept}");
    }
}

#[test]
fn kept_settings_per_backend_and_as_a_file() {
    let s = |v: serde_json::Value| -> oxid::state::backends::Settings {
        serde_json::from_value(v).unwrap()
    };
    // pg: a key=value conn_str can hold password=: nothing of it is kept; a URL loses its user.
    let k = kept(
        "pg",
        &s(serde_json::json!({ "conn_str": "host=db user=u password=pw", "schema_name": "x" })),
    );
    assert_eq!(
        serde_json::Value::Object(k),
        serde_json::json!({ "schema_name": "x" })
    );
    let k = kept(
        "pg",
        &s(serde_json::json!({ "conn_str": "postgres://u:pw@db:5432/tf?sslmode=disable" })),
    );
    assert_eq!(k["conn_str"], "postgres://db:5432/tf");
    // Only the keys of that backend, and inside an object only those listed.
    let k = kept(
        "http",
        &s(serde_json::json!({ "address": "https://h/s", "bucket": "b", "username": "u" })),
    );
    assert_eq!(k.keys().collect::<Vec<_>>(), ["address"]);
    let k = kept(
        "s3",
        &s(serde_json::json!({ "endpoints": { "s3": "http://m", "sts": "http://x" } })),
    );
    assert_eq!(k["endpoints"], serde_json::json!({ "s3": "http://m/" }));
    assert!(kept("unknown", &s(serde_json::json!({ "bucket": "b" }))).is_empty());
    // As a -backend-config file: HCL that reads back the same.
    let text = kept_as_hcl(&s(serde_json::json!({
        "bucket": "b${x}", "use_path_style": true, "endpoints": { "s3": "http://m/" },
    })));
    let back: oxid::state::backends::Settings = hcl::from_str(&text).unwrap();
    assert_eq!(back["bucket"], "b${x}", "{text}");
    assert_eq!(back["use_path_style"], true);
    assert_eq!(back["endpoints"]["s3"], "http://m/");
}

#[test]
fn a_sync_is_the_migrations_source_by_its_configured_settings() {
    use oxid::state::source::Source;
    let e = Source {
        label: "s3://b/k".into(),
        hash: Some("env-1".into()),
        config_hash: Some("cfg".into()),
        backend: true,
        ..Default::default()
    };
    // AWS_REGION set at the handback and not at the sync: another hash, the same settings.
    let s = Source {
        hash: Some("env-2".into()),
        ..e.clone()
    };
    assert!(same_source(&e, &s));
    assert!(!same_source(
        &e,
        &Source {
            config_hash: Some("other".into()),
            ..e.clone()
        }
    ));
    assert!(!same_source(
        &e,
        &Source {
            label: "pushed.tfstate".into(),
            backend: false,
            ..e.clone()
        }
    ));
    // Without config hashes (0.11.2 sources) the hash decides.
    let old = Source {
        config_hash: None,
        ..e.clone()
    };
    assert!(!same_source(&old, &s));
}

// ─── Through the binary ─────────────────────────────────────────────────────

fn state(r: &Root) -> String {
    let active = if r.is_pg() { "active" } else { "active = 1" };
    r.query(&format!(
        "SELECT state FROM migration_records WHERE {active}"
    ))
    .into_iter()
    .next()
    .unwrap_or_else(|| "none".into())
}

fn assessed_blocks_nothing(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let mut r = Root::new(
        base.path(),
        "app",
        &format!("{}{}", store.backend(), config(&["a"])),
        db,
    );
    r.ok(&["init"]);
    r.ok(&["workspace", "new", "other"]);
    r.set("OXID_WORKSPACE", "other");
    r.ok(&["migration", "assess"]);
    r.set("OXID_WORKSPACE", "default");
    r.ok(&["migration", "assess"]);
    assert_eq!(
        r.query("SELECT state FROM migration_records ORDER BY state"),
        ["assessed", "assessed"]
    );
    // An assessed workspace is deleted with its record.
    r.ok(&["workspace", "delete", "other"]);
    assert_eq!(r.query("SELECT state FROM migration_records").len(), 1);
    // A second assess shows the same record.
    let o = r.run(&["migration", "assess", "-json"], &[]);
    let v: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert!(v.to_string().contains("assessed"), "{}", text(&o));
    assert_eq!(r.query("SELECT id FROM migration_records").len(), 1);
    // A bare take-over over an assessed record ends it (aborted) and goes on.
    r.ok(&["apply", "-auto-approve", "-take-over"]);
    assert_eq!(state(&r), "none");
    assert_eq!(r.query("SELECT state FROM migration_records"), ["aborted"]);
    assert_eq!(r.last_write("default"), "apply");
    // A record past assessed (crafted) refuses a bare take-over, adopt-lineage and delete.
    r.ok(&["migration", "assess"]);
    r.exec("UPDATE migration_records SET state = 'snapshotted' WHERE state = 'assessed'");
    let t = r.fails(&["init", "-adopt-lineage"]);
    assert!(t.contains("adopting another lineage"), "{t}");
    let t = r.fails(&["apply", "-auto-approve", "-take-over"]);
    assert!(t.contains("a bare `-take-over` is refused"), "{t}");
    r.set("OXID_WORKSPACE", "third");
    r.ok(&["workspace", "new", "third"]);
    r.ok(&["migration", "assess"]);
    r.exec("UPDATE migration_records SET state = 'snapshotted' WHERE state = 'assessed'");
    r.set("OXID_WORKSPACE", "default");
    let t = r.fails(&["workspace", "delete", "third"]);
    assert!(t.contains("workspace migration in snapshotted"), "{t}");
    assert_eq!(
        r.query("SELECT name FROM workspaces WHERE name = 'third'")
            .len(),
        1
    );
}

#[test]
fn an_assessed_record_blocks_nothing() {
    for db in dbs() {
        assessed_blocks_nothing(db);
    }
}
