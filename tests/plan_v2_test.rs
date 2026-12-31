//! Saved plans in format `oxid-plan-v2` (design 0010, 12.4): the configuration and variable
//! digests are HMAC commitments with a per-workspace key (from the data key when the state is
//! encrypted, else the PostgreSQL plan key or an owner-only file beside the SQLite database), so
//! a plan file holds no unkeyed hash of a variable's value. `oxid-plan-v1` files are refused.
//! Built-in `terraform_data` only: no provider downloads. PostgreSQL variants need
//! `OXID_TEST_PG_URL`.

mod common;
#[path = "common/project.rs"]
mod project;

use oxid::state::commit_key::hkdf_sha256;
use project::{Db, Project};
use sha2::Digest;

/// RFC 5869, test case 1: the first 32 bytes of its output (one block).
#[test]
fn test_hkdf_sha256_rfc5869_case_1() {
    let salt: Vec<u8> = (0x00..=0x0c).collect();
    let info: Vec<u8> = (0xf0..=0xf9).collect();
    assert_eq!(
        hex::encode(hkdf_sha256(&[0x0b; 22], &salt, &info)),
        "3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf"
    );
}

/// RFC 5869, test case 3: empty salt and info (the key succession MAC's derivations).
#[test]
fn test_hkdf_sha256_rfc5869_case_3() {
    assert_eq!(
        hex::encode(hkdf_sha256(&[0x0b; 22], b"", b"")),
        "8da4e775a563c18f715f802a063c5a31b8a11f5c5ee1879ec3454e5f3c738d2d"
    );
}

const PASS: &str = "correct-horse-battery-staple-1";
const PASS2: &str = "correct-horse-battery-staple-2";

/// Values a dictionary attack would try first.
const DICTIONARY: &[&str] = &[
    "true",
    "false",
    "prod",
    "staging",
    "dev",
    "10",
    "1",
    "0",
    "admin",
    "password",
    "eu-west-1",
];

fn config(trigger: &str) -> String {
    let mut c = String::new();
    for (i, v) in DICTIONARY.iter().enumerate() {
        c.push_str(&format!("variable \"v{i}\" {{\n  default = \"{v}\"\n}}\n"));
    }
    c.push_str(&format!(
        "resource \"terraform_data\" \"a\" {{\n  input = \"{trigger}\"\n}}\n"
    ));
    c
}

fn json(text: &str) -> serde_json::Value {
    serde_json::from_str(text).unwrap_or_else(|e| panic!("{e}: {text}"))
}

fn sha(data: &[u8]) -> String {
    hex::encode(sha2::Sha256::digest(data))
}

/// The plan file at `name` and its body, both as JSON (a plain file).
fn plan_file(p: &Project, name: &str) -> (serde_json::Value, serde_json::Value) {
    let file = json(&std::fs::read_to_string(p.join(name)).unwrap());
    let body = json(file["body"].as_str().unwrap());
    (file, body)
}

/// Write `file` back with `body` (rehashed, as whoever edits a plain file can).
fn store(p: &Project, name: &str, mut file: serde_json::Value, body: &serde_json::Value) {
    let body = body.to_string();
    file["sha256"] = sha(body.as_bytes()).into();
    file["body"] = body.into();
    std::fs::write(p.join(name), file.to_string()).unwrap();
}

fn key_file(p: &Project) -> std::path::PathBuf {
    let dir = p.join(".oxid/oxid.db.plan-keys");
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("{}: {e}", dir.display()))
        .flatten()
        .map(|e| e.path())
        .collect();
    assert_eq!(files.len(), 1, "{files:?}");
    files.pop().unwrap()
}

/// The format, no unkeyed digest (the dictionary test), the SQLite key file (owner-only, not in
/// the database, not a table), and the plan applies.
#[test]
fn plan_files_hold_keyed_commitments_only_sqlite() {
    let p = Project::new(&Db::Sqlite, &config("one"));
    p.ok(&["init"]);
    p.ok(&["plan", "-out=p"]);
    let text = std::fs::read_to_string(p.join("p")).unwrap();
    let (file, body) = plan_file(&p, "p");
    assert_eq!(file["format"], "oxid-plan-v2");
    assert!(file.get("commit_kid").is_none(), "{file}");
    assert!(body.get("config_sha256").is_none(), "{body}");
    let commitment = body["config_commitment"].as_str().unwrap();
    assert_eq!(commitment.len(), 64);
    let vars = body["variables"].as_object().unwrap();
    assert_eq!(vars.len(), DICTIONARY.len(), "{body}");
    for (i, v) in DICTIONARY.iter().enumerate() {
        let name = format!("v{i}");
        // The value as it is, as JSON, as cty JSON with its type, and with its name.
        let forms = [
            v.to_string(),
            format!("\"{v}\""),
            format!("{{\"value\":\"{v}\",\"type\":\"string\"}}"),
            format!("{name}\0\"{v}\""),
        ];
        for form in forms {
            let digest = sha(form.as_bytes());
            assert!(
                !text.contains(&digest),
                "{name}: SHA-256 of {form:?} in the plan"
            );
        }
    }
    // Keyed: another workspace (another key) commits to the same values differently.
    let q = Project::new(&Db::Sqlite, &config("one"));
    q.ok(&["init"]);
    q.ok(&["plan", "-out=p"]);
    let (_, other) = plan_file(&q, "p");
    assert_ne!(other["variables"]["v0"], body["variables"]["v0"]);
    // The key: an owner-only file beside the database, never in it.
    let key_path = key_file(&p);
    let key = std::fs::read(&key_path).unwrap();
    assert_eq!(key.len(), 32);
    let db = std::fs::read(p.join(".oxid/oxid.db")).unwrap();
    assert!(!db.windows(32).any(|w| w == key.as_slice()));
    assert!(!text.contains(&hex::encode(&key)));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&key_path), 0o600);
        assert_eq!(mode(key_path.parent().unwrap()), 0o700);
    }
    let tables = p.ok(&[
        "query",
        "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name",
    ]);
    assert!(tables.contains("resources"), "{tables}");
    assert!(!tables.contains("plan_key"), "{tables}");
    // The same key for the next plan: it applies.
    p.ok(&["plan", "-out=p2"]);
    assert_eq!(std::fs::read(&key_path).unwrap(), key);
    let applied = p.ok(&["apply", "p2"]);
    assert!(applied.contains("1 added"), "{applied}");
}

/// A key file or directory others may read (a CI artifact restore) is made private again, with a
/// warning; one others may write, or a symlink, is refused; a damaged one is never replaced.
#[cfg(unix)]
#[test]
fn plan_key_file_modes() {
    use std::os::unix::fs::PermissionsExt;
    let p = Project::new(&Db::Sqlite, &config("one"));
    p.ok(&["init"]);
    p.ok(&["plan", "-out=p"]);
    let key = key_file(&p);
    let dir = key.parent().unwrap().to_path_buf();
    let chmod = |path: &std::path::Path, mode: u32| {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap()
    };
    let mode =
        |path: &std::path::Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
    chmod(&key, 0o644);
    chmod(&dir, 0o755);
    let out = p.ok(&["plan", "-out=q"]);
    assert!(
        out.contains("was readable by other users (mode 755)")
            && out.contains("(mode 644)")
            && out.contains("delete it and plan again to replace the key"),
        "{out}"
    );
    assert_eq!((mode(&key), mode(&dir)), (0o600, 0o700));
    chmod(&key, 0o666);
    let out = p.fails(&["apply", "p"]);
    assert!(out.contains("other users may write it (mode 666)"), "{out}");
    chmod(&key, 0o600);
    // A symlink in its place is not followed.
    let saved = std::fs::read(&key).unwrap();
    std::fs::rename(&key, p.join("real-key")).unwrap();
    std::os::unix::fs::symlink(p.join("real-key"), &key).unwrap();
    let out = p.fails(&["apply", "p"]);
    assert!(out.contains("it is a symlink"), "{out}");
    std::fs::remove_file(&key).unwrap();
    // A damaged key is refused, never replaced.
    std::fs::write(&key, b"short").unwrap();
    chmod(&key, 0o600);
    let out = p.fails(&["apply", "p"]);
    assert!(out.contains("is damaged"), "{out}");
    std::fs::write(&key, &saved).unwrap();
    p.ok(&["apply", "p"]);
}

/// Two first `plan -out`s at once agree on one key: the second plan's commitments check, and it
/// is refused only for the state the first one's apply changed.
#[test]
fn concurrent_first_plans_agree_on_one_key() {
    let p = Project::new(&Db::Sqlite, &config("one"));
    p.ok(&["init"]);
    let a = p.cmd(&["plan", "-out=a"], &[]).spawn().unwrap();
    let b = p.cmd(&["plan", "-out=b"], &[]).spawn().unwrap();
    assert!(a.wait_with_output().unwrap().status.success());
    assert!(b.wait_with_output().unwrap().status.success());
    key_file(&p);
    p.ok(&["apply", "a"]);
    let out = p.fails(&["apply", "b"]);
    assert!(
        out.contains("changed in state after this plan was made"),
        "{out}"
    );
}

/// A v1 file (0.11.3's format) is refused as an unsupported format, before anything else; a
/// changed commitment or key id is refused as a stale plan.
#[test]
fn v1_files_and_changed_commitments_are_refused() {
    let p = Project::new(&Db::Sqlite, &config("one"));
    p.ok(&["init"]);
    p.ok(&["plan", "-out=p"]);
    let original = std::fs::read(p.join("p")).unwrap();
    let (mut file, body) = plan_file(&p, "p");
    file["format"] = "oxid-plan-v1".into();
    std::fs::write(p.join("p"), file.to_string()).unwrap();
    let out = p.fails(&["apply", "p"]);
    assert!(
        out.contains("unsupported plan file format \"oxid-plan-v1\"")
            && out.contains("this oxid reads oxid-plan-v2")
            && out.contains("Re-run `oxid plan -out`"),
        "{out}"
    );
    let out = p.fails(&["show", "p"]);
    assert!(out.contains("unsupported plan file format"), "{out}");
    // The body changed, and its SHA-256 recomputed (anyone who can write the file can): the
    // MAC, which needs the key, refuses it before anything in it is read.
    for edit in [
        &(|b: &mut serde_json::Value| b["variables"]["v2"] = sha(b"\"prod\"").into())
            as &dyn Fn(&mut serde_json::Value),
        &|b| b["targets"] = serde_json::json!(["terraform_data.a"]),
        &|b| b["allow_stale_for"] = serde_json::json!([["terraform_data.a", null]]),
        &|b| b["cloud_identities"] = serde_json::Value::Null,
    ] {
        let (file, mut edited) = plan_file_from(&original);
        edit(&mut edited);
        store(&p, "p", file, &edited);
        let out = p.fails(&["apply", "p"]);
        assert!(
            out.contains("its MAC does not check") && out.contains("Nothing was applied"),
            "{out}"
        );
    }
    // A variable with another value at apply: named as that variable.
    std::fs::write(p.join("p"), &original).unwrap();
    let out = p.fails(&["apply", "-var", "v2=other", "p"]);
    assert!(out.contains("variable(s) v2 have other values"), "{out}");
    // A key id that is not this workspace's: the plan's key is gone.
    let (mut file, _) = plan_file_from(&original);
    file["commit_kid"] = "0123456789abcdef".into();
    store(&p, "p", file, &body);
    let out = p.fails(&["apply", "p"]);
    assert!(
        out.contains("Saved plan is stale: the workspace's plan key"),
        "{out}"
    );
    // The database restored without its key directory: the key is gone, said as that.
    std::fs::write(p.join("p"), &original).unwrap();
    let keys = p.join(".oxid/oxid.db.plan-keys");
    std::fs::rename(&keys, p.join("kept")).unwrap();
    let out = p.fails(&["apply", "p"]);
    assert!(
        out.contains("restored without its .plan-keys directory"),
        "{out}"
    );
    std::fs::remove_dir_all(&keys).unwrap();
    std::fs::rename(p.join("kept"), &keys).unwrap();
    p.ok(&["apply", "p"]);
}

fn plan_file_from(data: &[u8]) -> (serde_json::Value, serde_json::Value) {
    let file = json(std::str::from_utf8(data).unwrap());
    let body = json(file["body"].as_str().unwrap());
    (file, body)
}

/// Encrypted: the key is derived from the data key (no key file); a plan made before a rekey is
/// refused as stale (design 0010, 23 A11), and one made while a rekey had not finished applies
/// after it finished.
fn encrypted_plans_follow_the_data_key(db: &Db) {
    let mut p = Project::new(db, &config("one"));
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    p.set_env("OXID_TEST_PBKDF2_ROUNDS", "1000");
    p.ok(&["init"]);
    p.ok(&["plan", "-out=a"]);
    assert!(!p.join(".oxid/oxid.db.plan-keys").exists());
    let sealed = std::fs::read_to_string(p.join("a")).unwrap();
    assert!(
        sealed.starts_with("{\"format\":\"oxid-encrypted-1\""),
        "{sealed}"
    );
    // A finished rekey: the plan's key went with the old data key.
    p.set_env("OXID_STATE_OLD_PASSPHRASE", PASS);
    p.set_env("OXID_STATE_PASSPHRASE", PASS2);
    p.ok(&["state", "encryption", "rekey", "-auto-approve"]);
    p.unset_env("OXID_STATE_OLD_PASSPHRASE");
    let out = p.fails(&["apply", "a"]);
    assert!(
        out.contains("Saved plan is stale: a is sealed with data key")
            && out.contains("Plan again"),
        "{out}"
    );
    // Windows does not reap a killed run's locks before their lease ends (tests/WINDOWS.md).
    if cfg!(windows) {
        return;
    }
    // A rekey that stopped after writing its new key: a plan made then applies once it finished.
    p.set_env("OXID_STATE_OLD_PASSPHRASE", PASS2);
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    let o = p.run(
        &["state", "encryption", "rekey", "-auto-approve"],
        &[
            ("OXID_TEST_FAULT", "kill-at:encryption rekey:key-written"),
            ("OXID_TEST_LOCK_TTL_SECS", "10"),
        ],
    );
    assert!(!o.status.success());
    std::thread::sleep(std::time::Duration::from_millis(3500));
    p.unset_env("OXID_STATE_OLD_PASSPHRASE");
    p.ok(&["plan", "-out=b"]);
    p.set_env("OXID_STATE_OLD_PASSPHRASE", PASS2);
    p.ok(&["state", "encryption", "rekey", "-auto-approve"]);
    p.unset_env("OXID_STATE_OLD_PASSPHRASE");
    let applied = p.ok(&["apply", "b"]);
    assert!(applied.contains("1 added"), "{applied}");
}

#[test]
fn encrypted_plans_follow_the_data_key_sqlite() {
    encrypted_plans_follow_the_data_key(&Db::Sqlite);
}

#[test]
fn encrypted_plans_follow_the_data_key_postgres() {
    if let Some(db) = Db::pg() {
        encrypted_plans_follow_the_data_key(&db);
    }
}

/// PostgreSQL: the server's plan key (one row of the private `plan_keys`, no file); a login
/// that may not read it gets no plan file.
#[test]
fn postgres_plans_use_the_server_key() {
    let Some(db) = Db::pg() else { return };
    let p = Project::new(&db, &config("one"));
    p.ok(&["init"]);
    p.ok(&["plan", "-out=p"]);
    assert!(!p.join(".oxid/oxid.db.plan-keys").exists());
    assert_eq!(
        p.query("SELECT count(*) FROM plan_keys"),
        [Some("1".into())]
    );
    let (file, body) = plan_file(&p, "p");
    assert_eq!(file["format"], "oxid-plan-v2");
    assert!(body["config_commitment"].is_string(), "{body}");
    let Db::Pg { url, schema } = &db else {
        unreachable!()
    };
    // A plain read-only login: SELECT on oxid's tables, but not on plan_keys.
    let role = format!("k_ro_{}", &schema[schema.len() - 8..]);
    project::pg_run(
        url,
        None,
        &format!(
            "CREATE ROLE {role} LOGIN PASSWORD 'ro'; GRANT USAGE ON SCHEMA {schema} TO {role}; \
             GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO {role}; \
             REVOKE SELECT ON {schema}.plan_keys FROM {role}"
        ),
    )
    .unwrap();
    let (scheme, rest) = url.split_once("://").unwrap();
    let host = rest.rsplit_once('@').map_or(rest, |(_, h)| h);
    let ro_url = format!("{scheme}://{role}:ro@{host}");
    let o = p.run(&["plan", "-out=q"], &[("OXID_DATABASE_URL", &ro_url)]);
    let out = project::fails(o);
    assert!(
        out.contains("permission denied for function oxid_plan_key"),
        "{out}"
    );
    assert!(!p.join("q").exists(), "{out}");
    let o = p.run(&["apply", "p", "-json"], &[("OXID_DATABASE_URL", &ro_url)]);
    let out = project::fails(o);
    assert!(out.contains("\"code\":\"write_not_permitted\""), "{out}");
    let applied = p.ok(&["apply", "p"]);
    assert!(applied.contains("1 added"), "{applied}");
    let _ = project::pg_run(
        url,
        None,
        &format!("DROP OWNED BY {role}; DROP ROLE {role}"),
    );
}

/// The released 0.11.3 (`OXID_PREV_BIN`) refuses this build's v2 file as an unsupported
/// format, and this build refuses its v1 file likewise: no plan crosses versions.
#[test]
fn plans_never_cross_versions() {
    let Ok(prev) = std::env::var("OXID_PREV_BIN") else {
        eprintln!("skipped: OXID_PREV_BIN unset");
        return;
    };
    let p = Project::new(&Db::Sqlite, &config("one"));
    p.ok(&["init"]);
    p.ok(&["plan", "-out=v2"]);
    let mut old = p.cmd(&["plan", "-out=v1"], &[]);
    let o = std::process::Command::new(&prev)
        .args(old.get_args())
        .envs(old.get_envs().filter_map(|(k, v)| Some((k, v?))))
        .current_dir(p.path())
        .stdin(std::process::Stdio::null())
        .output()
        .unwrap();
    let _ = &mut old;
    project::ok(o);
    assert_eq!(plan_file(&p, "v1").0["format"], "oxid-plan-v1");
    let out = p.fails(&["apply", "v1"]);
    assert!(
        out.contains("unsupported plan file format \"oxid-plan-v1\""),
        "{out}"
    );
    let o = std::process::Command::new(&prev)
        .current_dir(p.path())
        .args(["-c", ".", "-w", ".oxid", "apply", "v2"])
        .env("NO_COLOR", "1")
        .stdin(std::process::Stdio::null())
        .output()
        .unwrap();
    let out = project::fails(o);
    assert!(
        out.contains("unsupported plan file format \"oxid-plan-v2\""),
        "{out}"
    );
    p.ok(&["apply", "v2"]);
}
