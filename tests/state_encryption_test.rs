//! Encryption at rest of oxid's state (design 0008, section 8),
//! through the real binary, on SQLite and on PostgreSQL (`OXID_TEST_PG_URL`, own schema).
//! The canary checks grep every place a secret could land: the database file (and its -wal,
//! -shm), a `pg_dump`, plan files, errored files, logs, `oxid query` and command output.
//! Key derivation runs with fewer PBKDF2 rounds (`OXID_TEST_PBKDF2_ROUNDS`, debug builds only).

mod common;
#[path = "common/project.rs"]
mod project;

use project::{Db, Project};

const PASS: &str = "correct-horse-battery-staple-1";
const PASS2: &str = "correct-horse-battery-staple-2";

/// The canary fixture: a sensitive variable, a provider-marked secret, an unmarked copy
/// (`terraform_data.output`, a connection string), a sensitive output, and a provisioner that
/// counts oxid's secrets in its environment.
/// [`CONFIG`] with its provisioner's command: `env | grep`, or PowerShell on Windows.
fn config() -> String {
    let count = match cfg!(windows) {
        true => {
            r#"    interpreter = ["powershell", "-NoProfile", "-Command"]
    command     = "@(Get-ChildItem env: | Where-Object Name -match '^(OXID_STATE|OXID_DATABASE_URL|TF_ENCRYPTION)').Count | Out-File -Encoding ascii envcount.txt""#
        }
        false => {
            r#"    command = "env | grep -c -E '^(OXID_STATE|OXID_DATABASE_URL|TF_ENCRYPTION)' > envcount.txt || true""#
        }
    };
    CONFIG.replace("COUNT_ENV", count)
}

/// The killed key change's lease: 10 s on unix, where a dead holder on this host is taken
/// over once its locks missed a renewal (three tenths of the lease, #122); 2 s on Windows,
/// which takes no lock over early (no reliable boot identifier), so the lease must end first.
const KILLED_TTL: &str = if cfg!(windows) { "2" } else { "10" };

/// After a simulated kill: on unix until the killed run missed a renewal (3 s), on Windows
/// until the [`KILLED_TTL`] lease ends.
fn killed_run_locks_expire() {
    let wait = if cfg!(windows) { 3000 } else { 3500 };
    std::thread::sleep(std::time::Duration::from_millis(wait));
}

const CONFIG: &str = r#"
terraform {
  required_providers {
    random = { source = "hashicorp/random", version = "3.6.3" }
  }
}
variable "db_password" {
  type      = string
  sensitive = true
}
resource "random_password" "p" { length = 24 }
resource "terraform_data" "db" {
  input = { user = "admin", password = var.db_password, generated = random_password.p.result }
}
resource "terraform_data" "derived" {
  input = "postgres://admin:${var.db_password}@db:5432/app"
  provisioner "local-exec" {
COUNT_ENV
  }
}
output "pw" {
  value     = terraform_data.db.output
  sensitive = true
}
"#;

fn canary() -> String {
    format!("CANARY-{}", uuid::Uuid::new_v4().simple())
}

/// A project on `db` with the canary fixture, `TF_VAR_db_password` and a passphrase set.
fn project(db: &Db) -> (Project, String) {
    let mut p = Project::new(db, &config());
    let secret = canary();
    p.set_env("TF_VAR_db_password", &secret);
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    p.set_env("OXID_TEST_PBKDF2_ROUNDS", "1000");
    (p, secret)
}

/// Where `needles` appear: the database (file, -wal, -shm as oxid leaves them, or a dump of the
/// schema), and every other file of the project but the configuration.
fn leaks(p: &Project, needles: &[&str]) -> Vec<String> {
    let mut found = Vec::new();
    let mut check = |what: String, bytes: &[u8]| {
        for n in needles {
            if bytes.windows(n.len()).any(|w| w == n.as_bytes()) {
                found.push(what.clone());
            }
        }
    };
    if let Some(dump) = pg_dump(p) {
        check("pg_dump".into(), dump.as_bytes());
    }
    let mut stack = vec![p.path().to_path_buf()];
    while let Some(dir) = stack.pop() {
        for e in std::fs::read_dir(&dir).unwrap().flatten() {
            let path = e.path();
            let name = path.file_name().unwrap().to_string_lossy().to_string();
            if path.is_dir() {
                if name != "providers" {
                    stack.push(path);
                }
                continue;
            }
            if name == "main.tf" || name.ends_with(".tfstate.orig") {
                continue;
            }
            check(path.display().to_string(), &std::fs::read(&path).unwrap());
        }
    }
    found
}

/// `pg_dump` of the project's schema.
fn pg_dump(p: &Project) -> Option<String> {
    let schema = p
        .env
        .iter()
        .find(|(k, _)| k == "OXID_DATABASE_SCHEMA")?
        .1
        .clone();
    let url = std::env::var("OXID_TEST_PG_URL").ok()?;
    // The local oxid-pg container's client, else a pg_dump on PATH (CI), else a throwaway one.
    let local = std::process::Command::new("docker")
        .args(["exec", "oxid-pg", "pg_dump", "-n", &schema])
        .arg(url.replace("127.0.0.1:5433", "127.0.0.1:5432"))
        .output()
        .ok()
        .filter(|o| o.status.success());
    let out = match local {
        Some(o) => o,
        None => std::process::Command::new("pg_dump")
            .args(["-n", &schema, &url])
            .output()
            .or_else(|_| {
                std::process::Command::new("docker")
                    .args(["run", "--rm", "--network", "host", "postgres:16", "pg_dump"])
                    .args(["-n", &schema, &url])
                    .output()
            })
            .ok()?,
    };
    assert!(
        out.status.success(),
        "pg_dump failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Some(String::from_utf8_lossy(&out.stdout).into_owned())
}

fn json(text: &str) -> serde_json::Value {
    serde_json::from_str(text).unwrap_or_else(|e| panic!("{e}: {text}"))
}

/// S1, S2, S5, S6: after init, apply, plan -out and a query, no secret is anywhere but where
/// it is printed on purpose; values stay queryable.
fn canary_nowhere(db: &Db) {
    let (p, secret) = project(db);
    let log = p.join("trace.log");
    let out_init = p.ok(&["init"]);
    let status = json(&p.stdout(&["state", "encryption", "status", "-json"]));
    assert_eq!(status["enabled"], true, "auto-enabled at init: {status}");
    let mut outputs = vec![out_init];
    let apply = p.run(
        &[
            "--log-file",
            "oxid.log",
            "apply",
            "-auto-approve",
            "-parallelism=2",
        ],
        &[("TF_LOG", "TRACE"), ("TF_LOG_PATH", log.to_str().unwrap())],
    );
    outputs.push(project::ok(apply));
    outputs.push(p.ok(&["plan", "-out", "tfplan"]));
    let generated = json(&p.stdout(&["output", "-json", "pw"]));
    assert_eq!(generated["password"], secret.as_str());
    let generated = generated["generated"].as_str().unwrap().to_string();
    if db.is_pg() {
        p.ok(&["state", "setup-query-role"]);
    }
    outputs.push(p.ok(&["query", "SELECT address, attributes_json FROM resources"]));
    outputs.push(p.ok(&["state", "list"]));
    // `state show` displays unmarked copies as 0.10 does (display does not change).
    p.ok(&["state", "show", "terraform_data.derived"]);
    for (i, text) in outputs.iter().enumerate() {
        assert!(
            !text.contains(&secret),
            "output {i} shows the canary:\n{text}"
        );
        assert!(
            !text.contains(&generated),
            "output {i} shows the password:\n{text}"
        );
    }
    let found = leaks(&p, &[&secret, &generated]);
    assert!(found.is_empty(), "secrets at rest in: {found:?}");
    // The provisioner saw none of oxid's secrets.
    assert_eq!(
        std::fs::read_to_string(p.join("envcount.txt"))
            .unwrap()
            .trim(),
        "0"
    );
    // The unmarked copy is sealed; ids stay queryable and equal `state show`'s.
    let derived =
        p.query("SELECT attributes_json FROM resources WHERE address = 'terraform_data.derived'");
    let derived = json(derived[0].as_deref().unwrap());
    assert!(
        derived["output"].as_str().unwrap().starts_with("oxenc:1:"),
        "{derived}"
    );
    assert!(
        !derived["id"].as_str().unwrap().starts_with("oxenc:"),
        "{derived}"
    );
    let status = json(&p.stdout(&["state", "encryption", "status", "-json"]));
    assert_eq!(status["mode"], "sensitive");
    assert_eq!(status["key_provider"], "passphrase");
    assert_eq!(status["unmigrated_rows"], 0);
    // The plan file is sealed and still applies.
    let plan = std::fs::read_to_string(p.join("tfplan")).unwrap();
    assert!(
        plan.starts_with("{\"format\":\"oxid-encrypted-1\""),
        "{plan}"
    );
    p.ok(&["show", "tfplan"]);
    p.ok(&["apply", "tfplan"]);
    // Wrapped keys are not for queries.
    let out = p.fails(&["query", "SELECT * FROM encryption_keys"]);
    assert!(!out.contains("wrapped_dek\":"), "{out}");
}

#[test]
fn test_canary_secrets_never_at_rest_sqlite() {
    canary_nowhere(&Db::Sqlite);
}

#[test]
fn test_canary_secrets_never_at_rest_postgres() {
    if let Some(db) = Db::pg() {
        canary_nowhere(&db);
    }
}

/// A sensitive output of a `terraform_remote_state`, read unmarked as OpenTofu reads it, copied
/// into a `terraform_data` and a plain output: shown where OpenTofu shows it, never stored in
/// plain text (database, -wal, `pg_dump`, plan file).
fn remote_state_secret_sealed(db: &Db) {
    let other = tempfile::tempdir().unwrap();
    let secret = canary();
    let state = serde_json::json!({
        "version": 4, "serial": 1, "lineage": "remote-canary",
        "outputs": { "pw": { "value": secret, "type": "string", "sensitive": true } },
        "resources": [],
    });
    let path = other.path().join("net.tfstate");
    std::fs::write(&path, state.to_string()).unwrap();
    let config = format!(
        r#"
data "terraform_remote_state" "net" {{
  backend = "local"
  config  = {{ path = "{}" }}
}}
resource "terraform_data" "copy" {{
  input = "conn:${{data.terraform_remote_state.net.outputs.pw}}"
}}
output "copied" {{ value = terraform_data.copy.output }}
"#,
        path.display().to_string().replace('\\', "/")
    );
    let mut p = Project::new(db, &config);
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    p.set_env("OXID_TEST_PBKDF2_ROUNDS", "1000");
    p.ok(&["init"]);
    p.ok(&["plan", "-out", "tfplan"]);
    // A saved plan's apply does not read the remote state again: the file carries its secret.
    p.ok(&["apply", "tfplan"]);
    p.ok(&["apply", "-auto-approve"]);
    // Not marked: the plain output shows it, as OpenTofu's does.
    let out = p.stdout(&["output", "-raw", "copied"]);
    assert_eq!(out, format!("conn:{secret}"));
    let found = leaks(&p, &[&secret]);
    assert!(
        found.is_empty(),
        "the remote state's secret at rest in {found:?}"
    );
}

#[test]
fn test_remote_state_secret_sealed_sqlite() {
    remote_state_secret_sealed(&Db::Sqlite);
}

#[test]
fn test_remote_state_secret_sealed_postgres() {
    if let Some(db) = Db::pg() {
        remote_state_secret_sealed(&db);
    }
}

/// S4: no key, a wrong key, another mode, a ciphertext moved to another row: refused, and
/// nothing written.
fn fail_closed(db: &Db) {
    let (mut p, secret) = project(db);
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    let checksum = |p: &Project| {
        // Every table that holds values (nothing written).
        p.query(
            "SELECT * FROM (
               SELECT address || ':' || CAST(attributes_json AS TEXT) AS v FROM resources
               UNION ALL SELECT id || ':' || COALESCE(CAST(attributes_json AS TEXT), '')
                 FROM resource_history
               UNION ALL SELECT output_name || ':' || output_value FROM resource_outputs
               UNION ALL SELECT id || ':' || COALESCE(CAST(planned_json AS TEXT), '')
                 FROM pending_ops) t ORDER BY v",
        )
    };
    let before = checksum(&p);
    p.unset_env("OXID_STATE_PASSPHRASE");
    for args in [
        &["plan"][..],
        &["state", "show", "terraform_data.db"],
        &["output", "pw"],
        &["state", "export"],
    ] {
        let out = p.fails(args);
        assert!(
            out.contains("encryption_key_missing") || out.contains("no key is configured"),
            "{args:?}: {out}"
        );
    }
    p.set_env("OXID_STATE_PASSPHRASE", "a-wrong-passphrase-entirely");
    let out = p.fails(&["plan"]);
    assert!(out.contains("does not open key"), "{out}");
    assert!(!out.contains("a-wrong-passphrase"), "{out}");
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    p.ok(&["plan", "-detailed-exitcode"]);
    p.set_env("OXID_STATE_ENCRYPTION_MODE", "full");
    let out = p.fails(&["plan"]);
    assert!(out.contains("encrypted in mode sensitive"), "{out}");
    p.unset_env("OXID_STATE_ENCRYPTION_MODE");
    // Another key provider (a passphrase workspace, a KMS key configured): the refusal names
    // the command that moves the workspace to it.
    p.unset_env("OXID_STATE_PASSPHRASE");
    p.set_env("OXID_STATE_ENCRYPTION", &gcp_block("a"));
    p.set_env("OXID_TEST_GCP_KMS_ENDPOINT", "http://127.0.0.1:9");
    p.set_env("GOOGLE_OAUTH_ACCESS_TOKEN", "unused");
    let out = p.fails(&["plan"]);
    assert!(out.contains("is a passphrase key"), "{out}");
    assert!(out.contains("oxid state encryption rotate-key"), "{out}");
    p.unset_env("OXID_STATE_ENCRYPTION");
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    assert_eq!(checksum(&p), before, "nothing written");
    // A sealed value copied to another row does not open there.
    let db_attrs =
        p.query("SELECT attributes_json FROM resources WHERE address = 'terraform_data.db'");
    let input = json(db_attrs[0].as_deref().unwrap())["input"].clone();
    let derived =
        p.query("SELECT attributes_json FROM resources WHERE address = 'terraform_data.derived'");
    let mut derived = json(derived[0].as_deref().unwrap());
    derived["output"] = input;
    p.exec(&format!(
        "UPDATE resources SET attributes_json = '{}' WHERE address = 'terraform_data.derived'",
        derived.to_string().replace('\'', "''")
    ));
    let out = p.fails(&["state", "show", "terraform_data.derived"]);
    assert!(out.contains("does not open with its key"), "{out}");
    assert!(!out.contains(&secret), "{out}");
    // A key row whose mode a DBA changed is refused (the runner names the mode).
    p.exec("UPDATE encryption_keys SET mode = 'full'");
    let out = p.fails(&["plan"]);
    assert!(out.contains("encrypted in mode full"), "{out}");
    // A deleted key row: the sealed values cannot be read.
    p.exec("DELETE FROM encryption_keys");
    let out = p.fails(&["state", "show", "terraform_data.db"]);
    assert!(out.contains("no key row"), "{out}");
    let out = p.fails(&["apply", "-auto-approve"]);
    assert!(out.contains("no key row"), "{out}");
}

#[test]
fn test_wrong_missing_or_mismatched_key_fails_closed_sqlite() {
    fail_closed(&Db::Sqlite);
}

#[test]
fn test_wrong_missing_or_mismatched_key_fails_closed_postgres() {
    if let Some(db) = Db::pg() {
        fail_closed(&db);
    }
}

/// A value no key opens stops a rekey with its row named and the way past it (the old data key
/// kept); the rekey resumed with `-drop-unreadable` drops it, lists its row and finishes.
fn rekey_unreadable_value(db: &Db) {
    let (mut p, _) = project(db);
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    // A sealed value moved to another row: no key opens it there.
    let db_attrs =
        p.query("SELECT attributes_json FROM resources WHERE address = 'terraform_data.db'");
    let input = json(db_attrs[0].as_deref().unwrap())["input"].clone();
    let derived =
        p.query("SELECT attributes_json FROM resources WHERE address = 'terraform_data.derived'");
    let mut derived = json(derived[0].as_deref().unwrap());
    derived["output"] = input;
    p.exec(&format!(
        "UPDATE resources SET attributes_json = '{}' WHERE address = 'terraform_data.derived'",
        derived.to_string().replace('\'', "''")
    ));
    p.set_env("OXID_STATE_OLD_PASSPHRASE", PASS);
    p.set_env("OXID_STATE_PASSPHRASE", PASS2);
    let out = p.fails(&["state", "encryption", "rekey", "-auto-approve"]);
    assert!(
        out.contains("a sealed value at resources terraform_data.derived attributes output"),
        "{out}"
    );
    assert!(out.contains("rekey -drop-unreadable"), "{out}");
    assert!(out.contains("still opens with the current key"), "{out}");
    // Stopped before it changed anything: the old key opens the workspace as before (before,
    // the new key rows were written first, and only the new key opened it).
    assert_eq!(p.query("SELECT kid FROM encryption_keys").len(), 1);
    p.unset_env("OXID_STATE_OLD_PASSPHRASE");
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    let status = p.ok(&["state", "encryption", "status"]);
    assert!(status.contains("terraform_data.derived"), "{status}");
    // The tampered value fails closed, as before the rekey; nothing says a key changed.
    let plan = p.fails(&["plan"]);
    assert!(plan.contains("does not open with its key"), "{plan}");
    assert!(!plan.contains("retired key"), "{plan}");
    p.set_env("OXID_STATE_OLD_PASSPHRASE", PASS);
    p.set_env("OXID_STATE_PASSPHRASE", PASS2);
    let out = p.ok(&[
        "state",
        "encryption",
        "rekey",
        "-drop-unreadable",
        "-auto-approve",
    ]);
    assert!(out.contains("dropped: terraform_data.derived"), "{out}");
    let keys = p.query("SELECT kid FROM encryption_keys");
    assert_eq!(keys.len(), 1, "the old data key is deleted: {keys:?}");
    p.unset_env("OXID_STATE_OLD_PASSPHRASE");
    p.ok(&["plan"]);
}

#[test]
fn test_rekey_names_an_unreadable_row_sqlite() {
    rekey_unreadable_value(&Db::Sqlite);
}

#[test]
fn test_rekey_names_an_unreadable_row_postgres() {
    if let Some(db) = Db::pg() {
        rekey_unreadable_value(&db);
    }
}

/// S8: rotate-key keeps every value and changes who opens it; rekey re-encrypts everything
/// with a new data key; disable decrypts; -lost-key drops what no key opens.
fn key_lifecycle(db: &Db) {
    let (mut p, secret) = project(db);
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    let values = |p: &Project| p.query("SELECT attributes_json FROM resources ORDER BY address");
    let before = values(&p);
    let kid =
        |p: &Project| json(&p.stdout(&["state", "encryption", "status", "-json"]))["kid"].clone();
    let kid1 = kid(&p);
    // rotate-key: the old passphrase no longer opens it, no value changed.
    p.set_env("OXID_STATE_OLD_PASSPHRASE", PASS);
    p.set_env("OXID_STATE_PASSPHRASE", PASS2);
    p.ok(&["state", "encryption", "rotate-key"]);
    p.unset_env("OXID_STATE_OLD_PASSPHRASE");
    assert_eq!(values(&p), before, "rotate-key changes no value");
    assert_eq!(kid(&p), kid1);
    p.ok(&["plan", "-detailed-exitcode"]);
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    p.fails(&["plan"]);
    // rekey: a new data key, every value sealed again, interrupted once and resumed.
    p.set_env("OXID_STATE_OLD_PASSPHRASE", PASS2);
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    let killed = p.run(
        &["state", "encryption", "rekey", "-auto-approve"],
        &[
            ("OXID_TEST_FAULT", "kill-encryption-batch:1"),
            ("OXID_TEST_LOCK_TTL_SECS", KILLED_TTL),
        ],
    );
    assert!(!killed.status.success());
    killed_run_locks_expire();
    p.unset_env("OXID_STATE_OLD_PASSPHRASE");
    // Status names the interrupted rekey and what finishes it (not `enable`).
    let t = p.ok(&["state", "encryption", "status"]);
    assert!(
        t.contains("A rekey was interrupted") && t.contains("encryption rekey` again"),
        "{t}"
    );
    assert!(!t.contains("encryption enable"), "{t}");
    // Mid-rekey the new key opens everything: -lost-key refuses to drop anything.
    let out = p.fails(&[
        "state",
        "encryption",
        "disable",
        "-lost-key",
        "-auto-approve",
    ]);
    assert!(out.contains("opens this workspace"), "{out}");
    p.ok(&["state", "encryption", "rekey", "-auto-approve"]);
    let kid2 = kid(&p);
    assert_ne!(kid2, kid1);
    assert_ne!(values(&p), before);
    let keys = p.query("SELECT kid FROM encryption_keys");
    assert_eq!(keys.len(), 1, "the old data key is deleted: {keys:?}");
    let out = p.stdout(&["output", "-json", "pw"]);
    assert!(out.contains(&secret));
    p.ok(&["plan", "-detailed-exitcode"]);
    // -lost-key while the key works: refused, nothing dropped.
    let out = p.fails(&[
        "state",
        "encryption",
        "disable",
        "-lost-key",
        "-auto-approve",
    ]);
    assert!(
        out.contains("the configured key opens this workspace"),
        "{out}"
    );
    // -lost-key without the key: values dropped, the workspace usable again.
    p.unset_env("OXID_STATE_PASSPHRASE");
    let out = p.ok(&[
        "state",
        "encryption",
        "disable",
        "-lost-key",
        "-auto-approve",
    ]);
    assert!(out.contains("dropped: terraform_data.db"), "{out}");
    assert_eq!(
        p.query("SELECT COUNT(*) FROM encryption_keys"),
        [Some("0".to_string())]
    );
    let ops = p.query(
        "SELECT operation FROM runs WHERE operation LIKE 'encryption%' AND status = 'succeeded'",
    );
    assert_eq!(ops, [Some("encryption disable -lost-key".to_string())]);
    let plan = p.run(&["plan", "-detailed-exitcode"], &[]);
    assert_eq!(plan.status.code(), Some(2), "{}", project::text(&plan));
}

#[test]
fn test_rotate_rekey_and_lost_key_sqlite() {
    key_lifecycle(&Db::Sqlite);
}

#[test]
fn test_rotate_rekey_and_lost_key_postgres() {
    if let Some(db) = Db::pg() {
        key_lifecycle(&db);
    }
}

/// An `enable` in mode full killed midway leaves plain values the next command refuses: the
/// refusal says to run enable again, and enable finishes it.
#[test]
fn test_interrupted_enable_refusal_says_to_run_enable_again() {
    let (mut p, _) = project(&Db::Sqlite);
    p.unset_env("OXID_STATE_PASSPHRASE");
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    p.set_env("OXID_STATE_ENCRYPTION_MODE", "full");
    let killed = p.run(
        &["state", "encryption", "enable", "-auto-approve"],
        &[
            ("OXID_TEST_FAULT", "kill-encryption-batch:1"),
            ("OXID_TEST_LOCK_TTL_SECS", KILLED_TTL),
        ],
    );
    assert!(!killed.status.success());
    killed_run_locks_expire();
    let out = p.fails(&["plan"]);
    assert!(
        out.contains("an `oxid state encryption enable` was interrupted")
            && out.contains("run `oxid state encryption enable` again"),
        "{out}"
    );
    p.ok(&["state", "encryption", "enable", "-auto-approve"]);
    p.ok(&["plan"]);
}

/// S3, S9: a workspace with rows and no key is warned about and never rewritten implicitly;
/// `enable` (killed once, resumed) encrypts it; `disable` decrypts it again.
fn enable_existing(db: &Db) {
    let (mut p, secret) = project(db);
    p.unset_env("OXID_STATE_PASSPHRASE");
    // 0.10 on PostgreSQL: sensitive outputs under pgcrypto, with the old key.
    p.set_env(
        "OXID_STATE_ENCRYPTION_KEY",
        "pgcrypto-key-of-0-10-0123456789",
    );
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    assert!(!leaks(&p, &[&secret]).is_empty(), "plain before enable");
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    let out = p.ok(&["plan"]);
    assert!(
        out.contains("encryption is configured but not enabled"),
        "{out}"
    );
    assert_eq!(
        p.query("SELECT COUNT(*) FROM encryption_keys"),
        [Some("0".to_string())]
    );
    let killed = p.run(
        &["state", "encryption", "enable", "-auto-approve"],
        &[
            ("OXID_TEST_FAULT", "kill-encryption-batch:1"),
            ("OXID_TEST_LOCK_TTL_SECS", KILLED_TTL),
        ],
    );
    assert!(!killed.status.success());
    killed_run_locks_expire();
    p.ok(&["state", "encryption", "enable", "-auto-approve"]);
    let status = json(&p.stdout(&["state", "encryption", "status", "-json"]));
    assert_eq!(status["unmigrated_rows"], 0, "{status}");
    if db.is_pg() {
        // The text says so too, also where the old key is not set (CI may still set it).
        p.unset_env("OXID_STATE_ENCRYPTION_KEY");
        let t = p.ok(&["state", "encryption", "status"]);
        assert!(
            t.contains("OXID_STATE_ENCRYPTION_KEY (0.10's pgcrypto key) is not needed while this workspace is encrypted"),
            "{t}"
        );
        // `disable` below moves the outputs back under pgcrypto: it needs the key again.
        p.set_env(
            "OXID_STATE_ENCRYPTION_KEY",
            "pgcrypto-key-of-0-10-0123456789",
        );
    }
    let generated = json(&p.stdout(&["output", "-json", "pw"]))["generated"]
        .as_str()
        .unwrap()
        .to_string();
    let found = leaks(&p, &[&secret, &generated]);
    assert!(found.is_empty(), "after enable: {found:?}");
    p.ok(&["plan", "-detailed-exitcode"]);
    p.ok(&["state", "encryption", "disable", "-auto-approve"]);
    assert_eq!(
        p.query("SELECT COUNT(*) FROM encryption_keys"),
        [Some("0".to_string())]
    );
    p.unset_env("OXID_STATE_PASSPHRASE");
    p.ok(&["plan", "-detailed-exitcode"]);
}

/// `enable` in mode full on a workspace with state: every value sealed, the plan unchanged.
#[test]
fn test_enable_existing_workspace_full_mode() {
    let (mut p, secret) = project(&Db::Sqlite);
    p.unset_env("OXID_STATE_PASSPHRASE");
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    p.set_env("OXID_STATE_ENCRYPTION_MODE", "full");
    p.ok(&[
        "state",
        "encryption",
        "enable",
        "-mode",
        "full",
        "-auto-approve",
    ]);
    for r in p.query("SELECT attributes_json FROM resources") {
        let r = json(r.as_deref().unwrap());
        for (k, v) in r.as_object().unwrap() {
            assert!(
                v.is_null() || v.as_str().is_some_and(|s| s.starts_with("oxenc:1:")),
                "{k}: {v}"
            );
        }
    }
    assert!(leaks(&p, &[&secret]).is_empty());
    p.ok(&["plan", "-detailed-exitcode"]);
}

#[test]
fn test_enable_existing_workspace_resumes_sqlite() {
    enable_existing(&Db::Sqlite);
}

#[test]
fn test_enable_existing_workspace_resumes_postgres() {
    if let Some(db) = Db::pg() {
        enable_existing(&db);
    }
}

/// A key change keeps its leased workspace lock however long it runs: renewed between batches,
/// also where a batch waits on nothing (SQLite's) and a renewal answers after the next batch
/// would start (it is waited for). Before, a re-encryption longer than the lease let it expire,
/// and another run could write rows sealed with the key being replaced.
fn key_change_keeps_its_lease(db: &Db) {
    let (mut p, _) = project(db);
    p.unset_env("OXID_STATE_PASSPHRASE");
    // As `enable_existing`: PostgreSQL's sensitive outputs under 0.10's pgcrypto key.
    p.set_env(
        "OXID_STATE_ENCRYPTION_KEY",
        "pgcrypto-key-of-0-10-0123456789",
    );
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    // A lease shorter than the whole change (three tables hold rows, each batch blocks), so it
    // lapses unless it is renewed between batches; the slack over one batch covers a busy
    // runner (the work before the first batch, commits). Windows runners are slower, so both
    // are larger there. In use a batch takes milliseconds and the lease is 10 minutes.
    let (ttl, batch) = if cfg!(windows) {
        ("24", "9")
    } else {
        ("12", "5")
    };
    let mut child = p
        .cmd(
            &["state", "encryption", "enable", "-auto-approve"],
            &[
                ("OXID_TEST_LOCK_TTL_SECS", ttl),
                ("OXID_TEST_BATCH_SECS", batch),
                // Each renewal answers after a second: later than the next batch would start.
                (
                    "OXID_TEST_FAULT",
                    "slow-encryption-batch:all,slow-renew:run",
                ),
            ],
        )
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let start = std::time::Instant::now();
    let mut seen = Vec::new();
    let mut expired = None;
    while child.try_wait().unwrap().is_none() {
        let expiry = p.query(&format!(
            "SELECT CAST(expires_at AS TEXT) FROM resource_locks WHERE resource_address = '{}'",
            oxid::state::models::WORKSPACE_LOCK_ADDRESS
        ));
        let now = chrono::Utc::now();
        // Compared as times (SQLite keeps RFC 3339 text, PostgreSQL a timestamp).
        for e in expiry.into_iter().flatten() {
            let at = chrono::DateTime::parse_from_rfc3339(&e)
                .or_else(|_| chrono::DateTime::parse_from_str(&e, "%Y-%m-%d %H:%M:%S%.f%#z"))
                .unwrap_or_else(|_| panic!("expires_at {e:?}"));
            if at <= now && expired.is_none() {
                expired = Some(format!("{e} at {now}"));
            }
            seen.push(format!("{:?}: {e}", start.elapsed()));
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let o = child.wait_with_output().unwrap();
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(
        expired.is_none(),
        "the key change's lock expired while it ran: {expired:?}\n{}\n{err}",
        seen.join("\n")
    );
    assert!(o.status.success(), "{err}");
    assert!(!seen.is_empty(), "the lock was never seen");
}

#[test]
fn test_key_change_keeps_its_lease_sqlite() {
    key_change_keeps_its_lease(&Db::Sqlite);
}

#[test]
fn test_key_change_keeps_its_lease_postgres() {
    if let Some(db) = Db::pg() {
        key_change_keeps_its_lease(&db);
    }
}

/// Mode `full`: every value is ciphertext at rest, ids included.
fn full_mode(db: &Db) {
    let (mut p, secret) = project(db);
    p.set_env("OXID_STATE_ENCRYPTION_MODE", "full");
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    let rows = p.query("SELECT attributes_json FROM resources");
    for r in rows {
        let r = json(r.as_deref().unwrap());
        for (k, v) in r.as_object().unwrap() {
            assert!(
                v.as_str().is_some_and(|s| s.starts_with("oxenc:1:")),
                "{k}: {v}"
            );
        }
    }
    if db.is_pg() {
        p.ok(&["state", "setup-query-role"]);
    }
    let out = p.ok(&["query", "SELECT attributes_json FROM resources"]);
    assert!(!out.contains(&secret), "{out}");
    p.ok(&["plan", "-detailed-exitcode"]);
    p.unset_env("OXID_STATE_PASSPHRASE");
    let out = p.fails(&[
        "state",
        "encryption",
        "disable",
        "-lost-key",
        "-auto-approve",
    ]);
    assert!(out.contains("refused in full mode"), "{out}");
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    // #168: so is a plain pending operation in mode full.
    p.exec(
        "INSERT INTO pending_ops (id, workspace_id, run_id, address, action, planned_json, \
         created_at) SELECT 'po-plain', id, NULL, 'terraform_data.db', 'update', \
         '{\"input\":\"x\"}', '2026-01-01T00:00:00Z' FROM workspaces WHERE name = 'default'",
    );
    let out = p.fails(&["plan"]);
    assert!(
        out.contains("pending operation at terraform_data.db is stored in plain"),
        "{out}"
    );
    p.exec("DELETE FROM pending_ops WHERE id = 'po-plain'");
    // A plain value written over a ciphertext by hand (a downgrade) is refused.
    let row = p.query("SELECT attributes_json FROM resources WHERE address = 'terraform_data.db'");
    let mut row = json(row[0].as_deref().unwrap());
    row["id"] = "chosen-by-the-dba".into();
    p.exec(&format!(
        "UPDATE resources SET attributes_json = '{}' WHERE address = 'terraform_data.db'",
        row.to_string().replace('\'', "''")
    ));
    let out = p.fails(&["plan"]);
    assert!(out.contains("stored in plain text"), "{out}");
}

#[test]
fn test_full_mode_sqlite() {
    full_mode(&Db::Sqlite);
}

#[test]
fn test_full_mode_postgres() {
    if let Some(db) = Db::pg() {
        full_mode(&db);
    }
}

/// S6: the errored-objects file of a failed state write is sealed, and `state recover` reads it.
fn errored_file(db: &Db) {
    let (p, secret) = project(db);
    p.ok(&["init"]);
    let failed = p.run(
        &["apply", "-auto-approve"],
        &[("OXID_TEST_FAULT", "fail-save:terraform_data.db")],
    );
    assert!(!failed.status.success(), "{}", project::text(&failed));
    let errored: Vec<_> = std::fs::read_dir(p.join(".oxid"))
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with("errored-"))
        .collect();
    assert_eq!(errored.len(), 1, "{}", project::text(&failed));
    let text = std::fs::read_to_string(errored[0].path()).unwrap();
    assert!(
        text.starts_with("{\"format\":\"oxid-encrypted-1\""),
        "{text}"
    );
    assert!(!text.contains(&secret));
    let path = errored[0].path();
    p.ok(&["state", "recover", path.to_str().unwrap()]);
    let shown = p.stdout(&["state", "show", "terraform_data.db"]);
    assert!(shown.contains("terraform_data.db"), "{shown}");
}

#[test]
fn test_errored_file_sealed_and_recovered_sqlite() {
    errored_file(&Db::Sqlite);
}

#[test]
fn test_errored_file_sealed_and_recovered_postgres() {
    if let Some(db) = Db::pg() {
        errored_file(&db);
    }
}

/// `state mv` and import keep values readable: moved values are bound to their new address,
/// imported sensitive values are sealed on the way in.
fn moves_and_imports(db: &Db) {
    let (p, secret) = project(db);
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p.ok(&["state", "mv", "terraform_data.db", "terraform_data.moved"]);
    let out = p.stdout(&["state", "show", "terraform_data.moved"]);
    assert!(out.contains("terraform_data.moved"), "{out}");
    p.ok(&["state", "mv", "terraform_data.moved", "terraform_data.db"]);
    // An unmarked copy sealed because it held a secret stays sealed through a move, which
    // evaluates no configuration.
    p.ok(&["state", "mv", "terraform_data.derived", "terraform_data.d2"]);
    let d2 = p.query("SELECT attributes_json FROM resources WHERE address = 'terraform_data.d2'");
    let d2 = json(d2[0].as_deref().unwrap());
    assert!(
        d2["output"].as_str().unwrap().starts_with("oxenc:1:"),
        "{d2}"
    );
    p.ok(&["state", "mv", "terraform_data.d2", "terraform_data.derived"]);
    p.ok(&["plan", "-detailed-exitcode"]);
    // Export, then import into a new workspace: sealed there too.
    p.ok(&["state", "export", "-out", "back.tfstate"]);
    p.ok(&["workspace", "new", "copy"]);
    p.ok(&["import", "tfstate", "-allow-shared-objects", "back.tfstate"]);
    std::fs::remove_file(p.join("back.tfstate")).unwrap();
    let found = leaks(&p, &[&secret]);
    assert!(found.is_empty(), "after import: {found:?}");
}

#[test]
fn test_moves_and_imports_stay_sealed_sqlite() {
    moves_and_imports(&Db::Sqlite);
}

#[test]
fn test_moves_and_imports_stay_sealed_postgres() {
    if let Some(db) = Db::pg() {
        moves_and_imports(&db);
    }
}

/// S3: tofu state encrypted with `pbkdf2` and `enforced = true` is
/// adopted by `init`, stored encrypted with the block's own key (no passphrase variable), and
/// plans no changes.
fn tofu_encrypted_adoption(db: &Db) {
    let Some(tofu) = project::tofu() else {
        return;
    };
    let config = r#"
variable "pass" {
  type      = string
  sensitive = true
}
variable "db_password" {
  type      = string
  sensitive = true
}
terraform {
  encryption {
    key_provider "pbkdf2" "main" {
      passphrase = var.pass
    }
    method "aes_gcm" "main" {
      keys = key_provider.pbkdf2.main
    }
    state {
      method   = method.aes_gcm.main
      enforced = true
    }
  }
}
resource "terraform_data" "db" {
  input = { user = "admin", password = var.db_password }
}
resource "terraform_data" "derived" { input = "postgres://admin:${var.db_password}@db/app" }
"#;
    let mut p = Project::new(db, config);
    let secret = canary();
    let pass = "correct horse battery staple";
    p.set_env("TF_VAR_pass", pass);
    p.set_env("TF_VAR_db_password", &secret);
    p.set_env("OXID_TEST_PBKDF2_ROUNDS", "1000");
    let tf = |args: &[&str]| {
        let mut cmd = std::process::Command::new(&tofu);
        cmd.current_dir(p.path())
            .args(args)
            .env("TF_VAR_pass", pass)
            .env("TF_VAR_db_password", &secret)
            .env("TF_IN_AUTOMATION", "1")
            .env("NO_COLOR", "1")
            .stdin(std::process::Stdio::null());
        project::ok(cmd.output().unwrap())
    };
    tf(&["init", "-input=false"]);
    tf(&["apply", "-auto-approve", "-input=false"]);
    p.ok(&["init"]);
    std::fs::rename(
        p.join("terraform.tfstate"),
        p.join("terraform.tfstate.orig"),
    )
    .unwrap();
    let _ = std::fs::remove_file(p.join("terraform.tfstate.backup"));
    let found = leaks(&p, &[&secret]);
    assert!(found.is_empty(), "plain after init: {found:?}");
    let status = json(&p.stdout(&["state", "encryption", "status", "-json"]));
    assert_eq!(status["enabled"], true, "{status}");
    let plan = project::text(&p.run(&["plan", "-detailed-exitcode"], &[]));
    assert!(plan.contains("No changes"), "{plan}");
    p.ok(&["apply", "-auto-approve"]);
    assert!(leaks(&p, &[&secret]).is_empty());
}

#[test]
fn test_tofu_encrypted_state_adopted_encrypted_sqlite() {
    tofu_encrypted_adoption(&Db::Sqlite);
}

#[test]
fn test_tofu_encrypted_state_adopted_encrypted_postgres() {
    if let Some(db) = Db::pg() {
        tofu_encrypted_adoption(&db);
    }
}

/// A value that only looks sealed (a provider or configuration string with the prefix) is
/// sealed like any other, in both modes, and reads back as itself.
#[test]
fn test_values_that_look_sealed_round_trip() {
    for mode in ["full", "sensitive"] {
        values_that_look_sealed(mode);
    }
}

fn values_that_look_sealed(mode: &str) {
    let mut p = Project::new(
        &Db::Sqlite,
        r#"
resource "terraform_data" "x" {
  input = "oxenc:1:deadbeefdeadbeef:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
}
output "x" { value = terraform_data.x.output }
"#,
    );
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    p.set_env("OXID_TEST_PBKDF2_ROUNDS", "1000");
    p.set_env("OXID_STATE_ENCRYPTION_MODE", mode);
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p.ok(&["plan", "-detailed-exitcode"]);
    let out = p.stdout(&["output", "-raw", "x"]);
    assert_eq!(
        out,
        "oxenc:1:deadbeefdeadbeef:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
    );
}

// ─── aws_kms against a local stub of the KMS API (no cloud) ───

/// A stub of KMS `Encrypt` and `Decrypt` (awsJson1.1 over HTTP/1.1, keep-alive) on 127.0.0.1:
/// a "ciphertext" is the request's key, context and plaintext as JSON, and `Decrypt` refuses
/// another key or context, as KMS does. Returns its URL.
fn kms_stub() -> String {
    use base64::Engine;
    use std::io::{BufRead, BufReader, Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut out = stream;
                loop {
                    let (mut target, mut len) = (String::new(), 0usize);
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 {
                            return;
                        }
                        let l = line.trim_end().to_ascii_lowercase();
                        if l.is_empty() {
                            break;
                        }
                        if let Some(v) = l.strip_prefix("x-amz-target:") {
                            target = v.trim().to_string();
                        }
                        if let Some(v) = l.strip_prefix("content-length:") {
                            len = v.trim().parse().unwrap_or(0);
                        }
                    }
                    let mut body = vec![0; len];
                    reader.read_exact(&mut body).unwrap();
                    let req: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
                    let b64 = base64::engine::general_purpose::STANDARD;
                    let (status, resp) = if target.ends_with(".encrypt") {
                        let blob = serde_json::json!({
                            "key": req["KeyId"], "ctx": req["EncryptionContext"], "pt": req["Plaintext"]
                        });
                        (
                            200,
                            serde_json::json!({
                                "CiphertextBlob": b64.encode(blob.to_string()), "KeyId": req["KeyId"]
                            }),
                        )
                    } else {
                        let blob: serde_json::Value = b64
                            .decode(req["CiphertextBlob"].as_str().unwrap_or(""))
                            .ok()
                            .and_then(|b| serde_json::from_slice(&b).ok())
                            .unwrap_or_default();
                        if blob["key"] == req["KeyId"] && blob["ctx"] == req["EncryptionContext"] {
                            (
                                200,
                                serde_json::json!({"Plaintext": blob["pt"], "KeyId": req["KeyId"]}),
                            )
                        } else {
                            (
                                400,
                                serde_json::json!({
                                    "__type": "InvalidCiphertextException", "message": "stub: wrong key or context"
                                }),
                            )
                        }
                    };
                    let text = resp.to_string();
                    let _ = write!(
                        out,
                        "HTTP/1.1 {status} X\r\nContent-Type: application/x-amz-json-1.1\r\nContent-Length: {}\r\n\r\n{text}",
                        text.len()
                    );
                }
            });
        }
    });
    url
}

/// aws_kms (offline): the key is wrapped with the workspace's encryption context, a runner
/// configured with another key is refused, and a wrapped key moved to another workspace does
/// not unwrap.
#[test]
fn test_aws_kms_against_a_stub() {
    let url = kms_stub();
    let key_a = "arn:aws:kms:eu-central-1:111122223333:key/aaaa";
    let block = |key: &str| {
        format!(
            "key_provider \"aws_kms\" \"main\" {{\n  kms_key_id = \"{key}\"\n  region = \"eu-central-1\"\n}}\n\
             method \"aes_gcm\" \"main\" {{\n  keys = key_provider.aws_kms.main\n}}\n\
             state {{\n  method = method.aes_gcm.main\n}}\n"
        )
    };
    let mut p = Project::new(&Db::Sqlite, &config());
    let secret = canary();
    p.set_env("TF_VAR_db_password", &secret);
    p.set_env("TF_ENCRYPTION", &block(key_a));
    p.set_env("AWS_ENDPOINT_URL_KMS", &url);
    p.set_env("AWS_ACCESS_KEY_ID", "AKIDSTUB");
    p.set_env("AWS_SECRET_ACCESS_KEY", "stub");
    p.set_env("AWS_EC2_METADATA_DISABLED", "true");
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    let status = json(&p.stdout(&["state", "encryption", "status", "-json"]));
    assert_eq!(status["key_provider"], "aws_kms", "{status}");
    assert!(leaks(&p, &[&secret]).is_empty());
    p.ok(&["plan", "-detailed-exitcode"]);
    let wrong = block("arn:aws:kms:eu-central-1:111122223333:key/bbbb");
    let out = project::fails(p.run(&["plan"], &[("TF_ENCRYPTION", &wrong)]));
    assert!(out.contains("not the configured"), "{out}");
    p.ok(&["workspace", "new", "other"]);
    p.ok(&["apply", "-auto-approve"]);
    p.exec(
        "UPDATE encryption_keys SET wrapped_dek = (SELECT k.wrapped_dek FROM encryption_keys k
           JOIN workspaces w ON w.id = k.workspace_id WHERE w.name = 'default')
         WHERE workspace_id = (SELECT id FROM workspaces WHERE name = 'other')",
    );
    let out = p.fails(&["plan"]);
    assert!(out.contains("InvalidCiphertextException"), "{out}");
}

// ─── gcp_kms against a local stub of Google's token endpoint and Cloud KMS (no cloud) ───

const GCP_TOKEN: &str = "stub-access-token-1";

/// A stub of an OAuth token endpoint (`POST /token`: `GCP_TOKEN` for a refresh token) and of
/// Cloud KMS `cryptoKeys.encrypt` and `decrypt` (`POST /v1/<key>:<op>`, bearer `GCP_TOKEN`
/// only): a "ciphertext" is the key, associated data and plaintext as JSON, and `decrypt`
/// refuses another key or associated data, as KMS does. Returns its URL.
fn gcp_stub() -> String {
    use base64::Engine;
    use std::io::{BufRead, BufReader, Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut out = stream;
                loop {
                    let (mut path, mut auth, mut len) = (String::new(), String::new(), 0usize);
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 {
                            return;
                        }
                        let l = line.trim_end();
                        if l.is_empty() {
                            break;
                        }
                        if let Some(rest) = l.strip_prefix("POST ") {
                            path = rest.split(' ').next().unwrap_or("").to_string();
                        }
                        let lower = l.to_ascii_lowercase();
                        if let Some(v) = lower.strip_prefix("authorization:") {
                            auth = l[l.len() - v.len()..].trim().to_string();
                        }
                        if let Some(v) = lower.strip_prefix("content-length:") {
                            len = v.trim().parse().unwrap_or(0);
                        }
                    }
                    let mut body = vec![0; len];
                    reader.read_exact(&mut body).unwrap();
                    let b64 = base64::engine::general_purpose::STANDARD;
                    let (status, resp) = if path == "/token" {
                        let form = String::from_utf8_lossy(&body).to_string();
                        match form.contains("refresh_token=stub-refresh") {
                            true => (
                                200,
                                serde_json::json!({"access_token": GCP_TOKEN, "expires_in": 3600}),
                            ),
                            false => (400, serde_json::json!({"error": "invalid_grant"})),
                        }
                    } else if auth != format!("Bearer {GCP_TOKEN}") {
                        (
                            401,
                            serde_json::json!({"error": {"message": "stub: bad token"}}),
                        )
                    } else {
                        let req: serde_json::Value =
                            serde_json::from_slice(&body).unwrap_or_default();
                        let (key, op) = path
                            .strip_prefix("/v1/")
                            .and_then(|p| p.rsplit_once(':'))
                            .unwrap_or_default();
                        let aad = &req["additionalAuthenticatedData"];
                        if op == "encrypt" {
                            let blob =
                                serde_json::json!({"key": key, "aad": aad, "pt": req["plaintext"]});
                            let ct = b64.encode(blob.to_string());
                            (200, serde_json::json!({ "ciphertext": ct, "name": key }))
                        } else {
                            let blob: serde_json::Value = b64
                                .decode(req["ciphertext"].as_str().unwrap_or(""))
                                .ok()
                                .and_then(|b| serde_json::from_slice(&b).ok())
                                .unwrap_or_default();
                            match blob["key"] == key && blob["aad"] == *aad {
                                true => (200, serde_json::json!({ "plaintext": blob["pt"] })),
                                false => (
                                    400,
                                    serde_json::json!({"error": {"message": "stub: Decryption failed"}}),
                                ),
                            }
                        }
                    };
                    let text = resp.to_string();
                    let _ = write!(
                        out,
                        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{text}",
                        text.len()
                    );
                }
            });
        }
    });
    url
}

/// gcp_kms (offline), with Application Default Credentials (a gcloud user file): the key is
/// wrapped with the workspace's associated data, a runner configured with another key is
/// refused, and a wrapped key moved to another workspace does not unwrap.
#[test]
fn test_gcp_kms_with_adc_against_a_stub() {
    let url = gcp_stub();
    let key_a = "projects/p/locations/europe-west3/keyRings/r/cryptoKeys/a";
    let block = |key: &str| {
        format!(
            "key_provider \"gcp_kms\" \"main\" {{\n  kms_encryption_key = \"{key}\"\n  key_length = 32\n}}\n\
             method \"aes_gcm\" \"main\" {{\n  keys = key_provider.gcp_kms.main\n}}\n\
             state {{\n  method = method.aes_gcm.main\n}}\n"
        )
    };
    let mut p = Project::new(&Db::Sqlite, &config());
    let adc = serde_json::json!({
        "type": "authorized_user", "client_id": "c", "client_secret": "s",
        "refresh_token": "stub-refresh", "token_uri": format!("{url}/token"),
    });
    p.write("adc.json", &adc.to_string());
    let secret = canary();
    p.set_env("TF_VAR_db_password", &secret);
    p.set_env("TF_ENCRYPTION", &block(key_a));
    p.set_env("OXID_TEST_GCP_KMS_ENDPOINT", &url);
    p.set_env(
        "GOOGLE_APPLICATION_CREDENTIALS",
        &p.join("adc.json").display().to_string(),
    );
    p.unset_env("GOOGLE_OAUTH_ACCESS_TOKEN");
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    let status = json(&p.stdout(&["state", "encryption", "status", "-json"]));
    assert_eq!(status["key_provider"], "gcp_kms", "{status}");
    assert!(leaks(&p, &[&secret, GCP_TOKEN]).is_empty());
    p.ok(&["plan", "-detailed-exitcode"]);
    let wrong = block("projects/p/locations/europe-west3/keyRings/r/cryptoKeys/b");
    let out = project::fails(p.run(&["plan"], &[("TF_ENCRYPTION", &wrong)]));
    assert!(out.contains("not the configured"), "{out}");
    p.ok(&["workspace", "new", "other"]);
    p.ok(&["apply", "-auto-approve"]);
    p.exec(
        "UPDATE encryption_keys SET wrapped_dek = (SELECT k.wrapped_dek FROM encryption_keys k
           JOIN workspaces w ON w.id = k.workspace_id WHERE w.name = 'default')
         WHERE workspace_id = (SELECT id FROM workspaces WHERE name = 'other')",
    );
    let out = p.fails(&["plan"]);
    assert!(out.contains("Decryption failed"), "{out}");
    // Cloud KMS's own command, not another cloud's.
    assert!(out.contains("gcloud kms keys versions restore"), "{out}");
    assert!(!out.contains("aws kms"), "{out}");
    // Cloud KMS that does not answer is said as that, naming it, not as a refusal of the key.
    let gone = [
        ("OXID_TEST_GCP_KMS_ENDPOINT", "http://127.0.0.1:9"),
        ("OXID_WORKSPACE", "default"),
    ];
    let out = project::fails(p.run(&["plan"], &gone));
    assert!(
        out.contains("did not answer") && out.contains("Cloud KMS at http://127.0.0.1:9"),
        "{out}"
    );
    assert!(!out.contains("refused the data key"), "{out}");
}

/// The variable a key provider reads its passphrase from (`passphrase = var.pass`) is not
/// passed to providers or provisioners (TF_VAR_pass), as oxid's own secrets are not.
#[test]
fn test_key_passphrase_variable_not_passed_to_children() {
    let mut p = Project::new(
        &Db::Sqlite,
        r#"
variable "pass" {
  type      = string
  sensitive = true
}
terraform {
  encryption {
    key_provider "pbkdf2" "main" {
      passphrase = var.pass
    }
    method "aes_gcm" "main" {
      keys = key_provider.pbkdf2.main
    }
    state {
      method = method.aes_gcm.main
    }
  }
}
resource "terraform_data" "x" {
  provisioner "local-exec" {
    command = "env | grep -c '^TF_VAR_pass=' > count.txt || true"
  }
}
"#,
    );
    p.set_env("TF_VAR_pass", "correct horse battery staple");
    p.set_env("OXID_TEST_PBKDF2_ROUNDS", "1000");
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    assert_eq!(
        std::fs::read_to_string(p.join("count.txt")).unwrap().trim(),
        "0"
    );
    let status = json(&p.stdout(&["state", "encryption", "status", "-json"]));
    assert_eq!(status["enabled"], true, "{status}");
}

/// An `enable` stopped before it compacted stays reported (`enable_unfinished`) across a
/// rotate-key and a rekey, which rewrite the key rows, and a compaction that could not finish
/// (SQLite: another connection reading, so the WAL is not truncated) does not clear it; an
/// `enable` that compacts does. Before, rotate-key and rekey dropped the flag, and any
/// compaction cleared it.
fn unfinished_enable_survives_key_changes(db: &Db) {
    let (mut p, _) = project(db);
    p.unset_env("OXID_STATE_PASSPHRASE");
    p.set_env(
        "OXID_STATE_ENCRYPTION_KEY",
        "pgcrypto-key-of-0-10-0123456789",
    );
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    let unfinished = |p: &Project| {
        json(&p.stdout(&["state", "encryption", "status", "-json"]))["enable_unfinished"].clone()
    };
    let o = p.run(
        &["state", "encryption", "enable", "-auto-approve"],
        &[
            ("OXID_TEST_FAULT", "kill-at:encryption enable:resealed"),
            ("OXID_TEST_LOCK_TTL_SECS", KILLED_TTL),
        ],
    );
    assert!(!o.status.success());
    killed_run_locks_expire();
    assert_eq!(unfinished(&p), true);
    p.set_env("OXID_STATE_OLD_PASSPHRASE", PASS);
    p.set_env("OXID_STATE_PASSPHRASE", PASS2);
    p.ok(&["state", "encryption", "rotate-key"]);
    p.unset_env("OXID_STATE_OLD_PASSPHRASE");
    assert_eq!(unfinished(&p), true, "after rotate-key");
    p.set_env("OXID_STATE_OLD_PASSPHRASE", PASS2);
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    let o = p.run(
        &["state", "encryption", "rekey", "-auto-approve"],
        &[
            ("OXID_TEST_FAULT", "kill-at:encryption rekey:keys-deleted"),
            ("OXID_TEST_LOCK_TTL_SECS", KILLED_TTL),
        ],
    );
    assert!(!o.status.success());
    killed_run_locks_expire();
    p.unset_env("OXID_STATE_OLD_PASSPHRASE");
    assert_eq!(
        unfinished(&p),
        true,
        "after a rekey killed before it compacted"
    );
    if !db.is_pg() {
        // A reader holds the WAL: the compaction cannot finish, so it stays unfinished.
        let reader = rusqlite::Connection::open(p.join(".oxid/oxid.db")).unwrap();
        reader
            .execute_batch("BEGIN; SELECT count(*) FROM resources;")
            .unwrap();
        let _ = p.run(&["state", "encryption", "enable", "-auto-approve"], &[]);
        assert_eq!(unfinished(&p), true, "after a blocked compaction");
        drop(reader);
    }
    p.ok(&["state", "encryption", "enable", "-auto-approve"]);
    assert_eq!(unfinished(&p), false);
}

#[test]
fn test_unfinished_enable_survives_key_changes_sqlite() {
    unfinished_enable_survives_key_changes(&Db::Sqlite);
}

#[test]
fn test_unfinished_enable_survives_key_changes_postgres() {
    if let Some(db) = Db::pg() {
        unfinished_enable_survives_key_changes(&db);
    }
}

/// A rekey killed after it wrote its new key: a runner with only the old key is told the rekey
/// did not finish and how to finish it (before: "a key row restored or changed by hand?"),
/// the new key alone opens the workspace, and the rekey run again finishes.
fn interrupted_rekey_says_so(db: &Db) {
    let (mut p, _) = project(db);
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p.set_env("OXID_STATE_OLD_PASSPHRASE", PASS);
    p.set_env("OXID_STATE_PASSPHRASE", PASS2);
    let o = p.run(
        &["state", "encryption", "rekey", "-auto-approve"],
        &[
            ("OXID_TEST_FAULT", "kill-at:encryption rekey:key-written"),
            ("OXID_TEST_LOCK_TTL_SECS", KILLED_TTL),
        ],
    );
    assert!(!o.status.success());
    killed_run_locks_expire();
    p.unset_env("OXID_STATE_OLD_PASSPHRASE");
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    let out = p.fails(&["state", "encryption", "status"]);
    assert!(
        out.contains("a rekey of it did not finish") && !out.contains("by hand"),
        "{out}"
    );
    p.set_env("OXID_STATE_PASSPHRASE", PASS2);
    p.ok(&["plan"]);
    p.set_env("OXID_STATE_OLD_PASSPHRASE", PASS);
    let st = p.ok(&["state", "encryption", "status"]);
    assert!(st.contains("A rekey was interrupted"), "{st}");
    p.ok(&["state", "encryption", "rekey", "-auto-approve"]);
    p.unset_env("OXID_STATE_OLD_PASSPHRASE");
    p.ok(&["plan"]);
}

#[test]
fn test_interrupted_rekey_says_so_sqlite() {
    interrupted_rekey_says_so(&Db::Sqlite);
}

#[test]
fn test_interrupted_rekey_says_so_postgres() {
    if let Some(db) = Db::pg() {
        interrupted_rekey_says_so(&db);
    }
}

/// Mode full, a plain value written outside oxid: commands refuse it as that (not as an
/// unfinished enable to run again), and `enable` and `rekey` refuse to seal it as if oxid had
/// written it; only `enable -accept-plain`, a person's decision (refused in agent mode,
/// recorded in the key row), does. Before, the refusal said to run `enable`, which sealed the
/// forged value, and `state show` presented it as trusted.
fn forged_plain_value_is_not_sealed(db: &Db) {
    let (mut p, _) = project(db);
    p.set_env("OXID_STATE_ENCRYPTION_MODE", "full");
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p.exec(match db.is_pg() {
        true => "UPDATE resources SET attributes_json = jsonb_set(attributes_json, '{input}', '\"forged-plain\"') WHERE address = 'terraform_data.db'",
        false => "UPDATE resources SET attributes_json = json_set(attributes_json, '$.input', 'forged-plain') WHERE address = 'terraform_data.db'",
    });
    let plan = p.fails(&["plan"]);
    assert!(plan.contains("written outside oxid"), "{plan}");
    assert!(!plan.contains("encryption enable` again"), "{plan}");
    let st = p.ok(&["state", "encryption", "status"]);
    assert!(st.contains("written outside oxid"), "{st}");
    let enable = p.fails(&["state", "encryption", "enable", "-auto-approve"]);
    assert!(enable.contains("written outside oxid"), "{enable}");
    p.set_env("OXID_STATE_OLD_PASSPHRASE", PASS);
    p.set_env("OXID_STATE_PASSPHRASE", PASS2);
    let rekey = p.fails(&["state", "encryption", "rekey", "-auto-approve"]);
    assert!(rekey.contains("written outside oxid"), "{rekey}");
    p.unset_env("OXID_STATE_OLD_PASSPHRASE");
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    p.fails(&["plan"]);
    let o = p.run(
        &[
            "state",
            "encryption",
            "enable",
            "-accept-plain",
            "-auto-approve",
        ],
        &[("OXID_AGENT_ID", "agent-1")],
    );
    assert!(!o.status.success(), "{}", project::text(&o));
    p.ok(&[
        "state",
        "encryption",
        "enable",
        "-accept-plain",
        "-auto-approve",
    ]);
    let meta = p.query("SELECT provider_meta FROM encryption_keys WHERE retired_at IS NULL");
    assert!(
        meta[0]
            .as_deref()
            .is_some_and(|m| m.contains("plain_accepted_at")),
        "{meta:?}"
    );
    p.ok(&["plan"]);
}

#[test]
fn test_forged_plain_value_is_not_sealed_sqlite() {
    forged_plain_value_is_not_sealed(&Db::Sqlite);
}

#[test]
fn test_forged_plain_value_is_not_sealed_postgres() {
    if let Some(db) = Db::pg() {
        forged_plain_value_is_not_sealed(&db);
    }
}

// ─── 0.11.4 (design 0010, 12) ───────────────────────────────────────────────

/// A plain fixture (nothing sensitive: no value is sealed) for the downgrade refusal.
const PLAIN_CONFIG: &str = "resource \"terraform_data\" \"a\" {\n  input = \"INPUT\"\n}\n";

/// Insert a succeeded run of `operation` at `at` with `provenance` (a crafted event).
fn crafted_run(p: &Project, id: &str, at: &str, operation: &str, provenance: &str) {
    p.exec(&format!(
        "INSERT INTO runs (id, workspace_id, started_at, completed_at, status, operation, \
         resources_planned, resources_succeeded, resources_failed, provenance_json) \
         SELECT '{id}', id, '{at}', '{at}', 'succeeded', '{operation}', 0, 0, 0, '{provenance}' \
         FROM workspaces WHERE name = 'default'"
    ));
}

/// #101: key rows deleted from a workspace with state. Without evidence that it was encrypted
/// it warns and writes plain, as before; with an `enable` event, or a newer run naming its kid
/// after a disable, a write is refused `encryption_downgrade` (reads warn).
fn downgrade_refused(db: &Db) {
    let mut p = Project::new(db, &PLAIN_CONFIG.replace("INPUT", "1"));
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    p.set_env("OXID_TEST_PBKDF2_ROUNDS", "1000");
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    let kid = p.query("SELECT kid FROM encryption_keys")[0]
        .clone()
        .unwrap();
    // Without evidence: the runs' `details.kid` (every state-writing run of an encrypted
    // workspace names its key) removed too, as on a workspace only 0.11.3 wrote.
    p.exec("DELETE FROM encryption_keys; UPDATE runs SET provenance_json = NULL");
    let input = |n: &str| p.write("main.tf", &PLAIN_CONFIG.replace("INPUT", n));
    input("2");
    let out = p.ok(&["apply", "-auto-approve"]);
    assert!(out.contains("not enabled for this workspace"), "{out}");
    // An enable event (recorded by 0.11.4's `encryption enable`).
    let event =
        format!(r#"{{"encryption_event":{{"kind":"enable","kid":"{kid}","status":"succeeded"}}}}"#);
    crafted_run(&p, "ev-enable", "2099-01-01T00:00:00Z", "plan", &event);
    input("3");
    let out = project::fails(p.run(&["apply", "-auto-approve", "-json"], &[]));
    assert!(
        out.contains("\"code\":\"encryption_downgrade\"")
            && out.contains("was encrypted (run ev-enable, key ")
            && out.contains(&kid)
            && out.contains("Nothing was written"),
        "{out}"
    );
    let out = p.ok(&["plan"]);
    assert!(out.contains("not enabled for this workspace"), "{out}");
    // A disable after it ends the evidence; a run naming its kid after that is evidence again.
    crafted_run(
        &p,
        "ev-disable",
        "2099-01-02T00:00:00Z",
        "encryption disable",
        "{}",
    );
    p.ok(&["apply", "-auto-approve"]);
    // `provenance.details` is the `provenance_json` column.
    let details = format!(r#"{{"kid":"{kid}"}}"#);
    crafted_run(&p, "ev-kid", "2099-01-03T00:00:00Z", "apply", &details);
    input("4");
    let out = p.fails(&["apply", "-auto-approve"]);
    assert!(out.contains("was encrypted (run ev-kid"), "{out}");
    // `enable` is the way back.
    p.ok(&["state", "encryption", "enable", "-auto-approve"]);
    p.ok(&["apply", "-auto-approve"]);
}

#[test]
fn test_downgrade_refused_on_evidence_sqlite() {
    downgrade_refused(&Db::Sqlite);
}

#[test]
fn test_downgrade_refused_on_evidence_postgres() {
    if let Some(db) = Db::pg() {
        downgrade_refused(&db);
    }
}

/// Rewrite the retired key rows' metadata with `edit` (a key table changed by hand, or by
/// 0.11.3's `rotate-key`, which drops `successor`).
fn edit_retired_meta(p: &Project, edit: impl Fn(&mut serde_json::Value)) {
    let kids = p.query("SELECT kid FROM encryption_keys WHERE retired_at IS NOT NULL");
    assert!(!kids.is_empty());
    for kid in kids.into_iter().flatten() {
        let meta = p.query(&format!(
            "SELECT provider_meta FROM encryption_keys WHERE kid = '{kid}'"
        ));
        let mut meta = json(meta[0].as_deref().unwrap());
        edit(&mut meta);
        p.exec(&format!(
            "UPDATE encryption_keys SET provider_meta = '{meta}' WHERE kid = '{kid}'"
        ));
    }
}

/// Kill a rekey from `old` to `new` at `step`.
fn killed_rekey(p: &mut Project, old: &str, new: &str, step: &str) {
    p.set_env("OXID_STATE_OLD_PASSPHRASE", old);
    p.set_env("OXID_STATE_PASSPHRASE", new);
    let fault = format!("kill-at:encryption rekey:{step}");
    let o = p.run(
        &["state", "encryption", "rekey", "-auto-approve"],
        &[
            ("OXID_TEST_FAULT", &fault),
            ("OXID_TEST_LOCK_TTL_SECS", KILLED_TTL),
        ],
    );
    assert!(!o.status.success(), "{}", project::text(&o));
    killed_run_locks_expire();
    p.unset_env("OXID_STATE_OLD_PASSPHRASE");
}

fn current_kid(p: &Project) -> String {
    p.query("SELECT kid FROM encryption_keys WHERE retired_at IS NULL")[0]
        .clone()
        .unwrap()
}

/// The `encryption` block of a gcp_kms key `name` on the stub.
fn gcp_block(name: &str) -> String {
    format!(
        "key_provider \"gcp_kms\" \"main\" {{\n  kms_encryption_key = \"projects/p/locations/l/keyRings/r/cryptoKeys/{name}\"\n  key_length = 32\n}}\n\
         method \"aes_gcm\" \"main\" {{\n  keys = key_provider.gcp_kms.main\n}}\n\
         state {{\n  method = method.aes_gcm.main\n}}\n"
    )
}

/// #102 with a KMS key: a retired key vouches for the current one (`successor`, a MAC with
/// the retired data key); `rotate-key` keeps it; without it (or with a forged one) the
/// workspace is refused `key_succession_unverified`, and `rekey` recovers with a fresh key,
/// never trusting a value sealed with the unverified one.
#[test]
fn test_key_succession_with_kms() {
    let url = gcp_stub();
    let mut p = Project::new(&Db::Sqlite, &config());
    let adc = serde_json::json!({
        "type": "authorized_user", "client_id": "c", "client_secret": "s",
        "refresh_token": "stub-refresh", "token_uri": format!("{url}/token"),
    });
    p.write("adc.json", &adc.to_string());
    let secret = canary();
    p.set_env("TF_VAR_db_password", &secret);
    p.set_env("OXID_TEST_GCP_KMS_ENDPOINT", &url);
    let adc_path = p.join("adc.json").display().to_string();
    p.set_env("GOOGLE_APPLICATION_CREDENTIALS", &adc_path);
    p.unset_env("GOOGLE_OAUTH_ACCESS_TOKEN");
    p.set_env("OXID_STATE_ENCRYPTION", &gcp_block("a"));
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    let kms_rekey = |p: &mut Project, old: &str, new: &str, step: &str| {
        p.set_env("OXID_STATE_OLD_ENCRYPTION", &gcp_block(old));
        p.set_env("OXID_STATE_ENCRYPTION", &gcp_block(new));
        let fault = format!("kill-at:encryption rekey:{step}");
        let o = p.run(
            &["state", "encryption", "rekey", "-auto-approve"],
            &[
                ("OXID_TEST_FAULT", &fault),
                ("OXID_TEST_LOCK_TTL_SECS", KILLED_TTL),
            ],
        );
        assert!(!o.status.success(), "{}", project::text(&o));
        killed_run_locks_expire();
        p.unset_env("OXID_STATE_OLD_ENCRYPTION");
    };
    kms_rekey(&mut p, "a", "b", "key-written");
    p.ok(&["plan", "-detailed-exitcode"]);
    let meta = p.query("SELECT provider_meta FROM encryption_keys WHERE retired_at IS NOT NULL");
    let successor = json(meta[0].as_deref().unwrap())["successor"].clone();
    assert_eq!(successor["kid"], current_kid(&p).as_str(), "{successor}");
    // rotate-key keeps it: the succession still verifies.
    p.set_env("OXID_STATE_OLD_ENCRYPTION", &gcp_block("b"));
    p.set_env("OXID_STATE_ENCRYPTION", &gcp_block("c"));
    p.ok(&["state", "encryption", "rotate-key"]);
    p.unset_env("OXID_STATE_OLD_ENCRYPTION");
    p.ok(&["plan", "-detailed-exitcode"]);
    // A forged MAC, then none at all (0.11.3's rotate-key drops it): refused, reads and writes.
    edit_retired_meta(&p, |m| m["successor"]["mac"] = "00".repeat(32).into());
    let out = project::fails(p.run(&["plan", "-json"], &[]));
    assert!(
        out.contains("\"code\":\"key_succession_unverified\"") && out.contains("does not vouch"),
        "{out}"
    );
    edit_retired_meta(&p, |m| {
        m.as_object_mut().unwrap().remove("successor");
    });
    let out = p.fails(&["apply", "-auto-approve"]);
    assert!(out.contains("does not vouch for its current key"), "{out}");
    // Recovery: a fresh key from the retired (trusted) one; the unverified row is gone.
    let unverified = current_kid(&p);
    let out = p.ok(&["state", "encryption", "rekey", "-auto-approve"]);
    let kids = p.query("SELECT kid FROM encryption_keys");
    assert_eq!(kids.len(), 1, "{kids:?}\n{out}");
    assert_ne!(kids[0].as_deref(), Some(unverified.as_str()));
    let attrs = p.query("SELECT attributes_json FROM resources");
    assert!(
        attrs.iter().flatten().all(|a| !a.contains(&unverified)),
        "{attrs:?}"
    );
    p.ok(&["plan", "-detailed-exitcode"]);
    assert!(leaks(&p, &[&secret]).is_empty());
    // Values the unverified key sealed are refused, and nothing changes.
    kms_rekey(&mut p, "c", "d", "resealed");
    edit_retired_meta(&p, |m| {
        m.as_object_mut().unwrap().remove("successor");
    });
    let before = p.query("SELECT kid FROM encryption_keys ORDER BY kid");
    let out = p.fails(&["state", "encryption", "rekey", "-auto-approve"]);
    assert!(out.contains("sealed with the unverified key"), "{out}");
    assert_eq!(
        p.query("SELECT kid FROM encryption_keys ORDER BY kid"),
        before
    );
    assert!(p.fails(&["plan"]).contains("does not vouch"));
}

/// #102, `lost_key` (design 0010, 12.2): a retired row `disable -lost-key` flagged never
/// vouches and is never asked to. A current KMS key whose retired rows are all `lost_key`
/// opens while no value is sealed with theirs; the flag set by hand on a row that still seals
/// values is refused like any unverified succession.
#[test]
fn test_lost_key_rows_need_no_succession() {
    let url = gcp_stub();
    let mut p = Project::new(&Db::Sqlite, &config());
    let adc = serde_json::json!({
        "type": "authorized_user", "client_id": "c", "client_secret": "s",
        "refresh_token": "stub-refresh", "token_uri": format!("{url}/token"),
    });
    p.write("adc.json", &adc.to_string());
    p.set_env("TF_VAR_db_password", &canary());
    p.set_env("OXID_TEST_GCP_KMS_ENDPOINT", &url);
    let adc_path = p.join("adc.json").display().to_string();
    p.set_env("GOOGLE_APPLICATION_CREDENTIALS", &adc_path);
    p.unset_env("GOOGLE_OAUTH_ACCESS_TOKEN");
    p.set_env("OXID_STATE_ENCRYPTION", &gcp_block("a"));
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    let lost = |m: &mut serde_json::Value| {
        m.as_object_mut().unwrap().remove("successor");
        m["lost_key"] = true.into();
    };
    for (step, opens) in [("key-written", false), ("resealed", true)] {
        let (old, new) = match step {
            "key-written" => ("a", "b"),
            _ => ("b", "c"),
        };
        p.set_env("OXID_STATE_OLD_ENCRYPTION", &gcp_block(old));
        p.set_env("OXID_STATE_ENCRYPTION", &gcp_block(new));
        let fault = format!("kill-at:encryption rekey:{step}");
        let o = p.run(
            &["state", "encryption", "rekey", "-auto-approve"],
            &[
                ("OXID_TEST_FAULT", &fault),
                ("OXID_TEST_LOCK_TTL_SECS", KILLED_TTL),
            ],
        );
        assert!(!o.status.success(), "{}", project::text(&o));
        killed_run_locks_expire();
        p.unset_env("OXID_STATE_OLD_ENCRYPTION");
        let meta =
            p.query("SELECT provider_meta FROM encryption_keys WHERE retired_at IS NOT NULL");
        let kept = meta.clone();
        edit_retired_meta(&p, lost);
        let o = p.run(&["plan", "-json"], &[]);
        let out = project::text(&o);
        match opens {
            // Every value is sealed with the new key: the lost rows vouch for nothing needed.
            true => assert!(o.status.success(), "{step}: {out}"),
            // Values still sealed with the flagged row's key: refused.
            false => assert!(
                out.contains("\"code\":\"key_succession_unverified\""),
                "{step}: {out}"
            ),
        }
        // Put the rows back as the rekey left them and finish it.
        let kids = p.query("SELECT kid FROM encryption_keys WHERE retired_at IS NOT NULL");
        for (kid, meta) in kids.iter().flatten().zip(kept.iter().flatten()) {
            p.exec(&format!(
                "UPDATE encryption_keys SET provider_meta = '{meta}' WHERE kid = '{kid}'"
            ));
        }
        p.set_env("OXID_STATE_OLD_ENCRYPTION", &gcp_block(old));
        p.ok(&["state", "encryption", "rekey", "-auto-approve"]);
        p.unset_env("OXID_STATE_OLD_ENCRYPTION");
        p.ok(&["plan", "-detailed-exitcode"]);
    }
}

/// #102, passphrase keys: a row that unwraps with the configured passphrase proves its maker
/// held it, so a rekey interrupted the way 0.11.3 leaves one (retired rows without
/// `successor`) is resumed and finished with every value intact (design 0010, 12.2).
fn passphrase_rekey_without_successor(db: &Db) {
    let (mut p, secret) = project(db);
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    let before = p.stdout(&["output", "-json"]);
    killed_rekey(&mut p, PASS, PASS2, "key-written");
    edit_retired_meta(&p, |m| {
        m.as_object_mut().unwrap().remove("successor");
    });
    p.ok(&["plan", "-detailed-exitcode"]);
    p.ok(&["state", "encryption", "rekey", "-auto-approve"]);
    assert_eq!(p.query("SELECT kid FROM encryption_keys").len(), 1);
    p.ok(&["plan", "-detailed-exitcode"]);
    assert_eq!(p.stdout(&["output", "-json"]), before);
    assert!(leaks(&p, &[&secret]).is_empty());
}

#[test]
fn test_passphrase_rekey_without_successor_sqlite() {
    passphrase_rekey_without_successor(&Db::Sqlite);
}

#[test]
fn test_passphrase_rekey_without_successor_postgres() {
    if let Some(db) = Db::pg() {
        passphrase_rekey_without_successor(&db);
    }
}

/// #201: Cloud KMS through a token endpoint that accepts the connection and never answers:
/// the whole call (token fetch included) ends at its deadline, said as KMS not answering.
#[test]
fn test_gcp_kms_token_fetch_has_a_deadline() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        // Held open, never read or answered.
        let held: Vec<_> = listener.incoming().flatten().collect();
        drop(held);
    });
    let mut p = Project::new(&Db::Sqlite, &PLAIN_CONFIG.replace("INPUT", "1"));
    let adc = serde_json::json!({
        "type": "authorized_user", "client_id": "c", "client_secret": "s",
        "refresh_token": "stub-refresh", "token_uri": format!("{url}/token"),
    });
    p.write("adc.json", &adc.to_string());
    p.set_env(
        "TF_ENCRYPTION",
        "key_provider \"gcp_kms\" \"main\" {\n  kms_encryption_key = \"projects/p/locations/l/keyRings/r/cryptoKeys/k\"\n  key_length = 32\n}\n\
         method \"aes_gcm\" \"main\" {\n  keys = key_provider.gcp_kms.main\n}\n\
         state {\n  method = method.aes_gcm.main\n}\n",
    );
    p.set_env("OXID_TEST_GCP_KMS_ENDPOINT", &url);
    p.set_env(
        "GOOGLE_APPLICATION_CREDENTIALS",
        &p.join("adc.json").display().to_string(),
    );
    p.unset_env("GOOGLE_OAUTH_ACCESS_TOKEN");
    p.set_env("OXID_TEST_KMS_DEADLINE_MS", "1500");
    p.ok(&["init"]);
    let started = std::time::Instant::now();
    let out = p.fails(&["apply", "-auto-approve"]);
    assert!(
        started.elapsed() < std::time::Duration::from_secs(30),
        "{:?}",
        started.elapsed()
    );
    assert!(
        out.contains("did not answer") && out.contains("no answer within 1.5 s"),
        "{out}"
    );
    assert!(!out.contains("stub-refresh"), "{out}");
}

/// #168: a plain history value written by hand in mode full is refused as plain.
#[test]
fn test_plain_history_value_refused_in_full_mode() {
    let (mut p, _) = project(&Db::Sqlite);
    p.set_env("OXID_STATE_ENCRYPTION_MODE", "full");
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p.ok(&["history", "terraform_data.db"]);
    p.exec(
        "INSERT INTO resource_history (id, workspace_id, address, action, attributes_json, \
         run_id, captured_at) SELECT 'h-plain', id, 'terraform_data.db', 'update', \
         '{\"input\":\"x\"}', NULL, '2099-01-01T00:00:00Z' FROM workspaces WHERE name = 'default'",
    );
    let out = p.fails(&["history", "terraform_data.db"]);
    assert!(out.contains("stored in plain"), "{out}");
}

/// A current KMS key with no retired row is checked against the kid the newest run recorded:
/// a key row swapped in by hand (every row deleted, one fresh current row inserted) is refused
/// `key_succession_unverified`, not trusted for lack of a retired row to ask.
#[test]
fn test_swapped_in_kms_key_without_retired_row_is_refused() {
    let url = gcp_stub();
    let mut p = Project::new(&Db::Sqlite, &config());
    let adc = serde_json::json!({
        "type": "authorized_user", "client_id": "c", "client_secret": "s",
        "refresh_token": "stub-refresh", "token_uri": format!("{url}/token"),
    });
    p.write("adc.json", &adc.to_string());
    p.set_env("TF_VAR_db_password", &canary());
    p.set_env("OXID_TEST_GCP_KMS_ENDPOINT", &url);
    let adc_path = p.join("adc.json").display().to_string();
    p.set_env("GOOGLE_APPLICATION_CREDENTIALS", &adc_path);
    p.unset_env("GOOGLE_OAUTH_ACCESS_TOKEN");
    p.set_env("OXID_STATE_ENCRYPTION", &gcp_block("a"));
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    // A second valid KMS row (a rekey killed once every value is resealed with it).
    p.set_env("OXID_STATE_OLD_ENCRYPTION", &gcp_block("a"));
    p.set_env("OXID_STATE_ENCRYPTION", &gcp_block("b"));
    let o = p.run(
        &["state", "encryption", "rekey", "-auto-approve"],
        &[
            ("OXID_TEST_FAULT", "kill-at:encryption rekey:resealed"),
            ("OXID_TEST_LOCK_TTL_SECS", KILLED_TTL),
        ],
    );
    assert!(!o.status.success(), "{}", project::text(&o));
    killed_run_locks_expire();
    p.unset_env("OXID_STATE_OLD_ENCRYPTION");
    p.ok(&["plan", "-detailed-exitcode"]);
    // The writer's edit: the retired row gone, and no rekey run to explain the new key.
    p.exec("DELETE FROM encryption_keys WHERE retired_at IS NOT NULL");
    p.exec("UPDATE runs SET status = 'failed' WHERE operation LIKE 'encryption rekey%'");
    let out = project::fails(p.run(&["plan", "-json"], &[]));
    assert!(
        out.contains("\"code\":\"key_succession_unverified\"") && out.contains("is not the key"),
        "{out}"
    );
}
