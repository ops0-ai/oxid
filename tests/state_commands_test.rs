//! The 0.10 state commands end to end (design 0007, 5.1, 5.4, 5.5, 5.9, 5.11, 4.9): `taint`,
//! `untaint`, `state replace-provider`, `state migrate`, `import tfstate -`, `history` of those
//! rows, the `enforced` encryption refusals and the non-literal local backend path. On SQLite
//! and, with `OXID_TEST_PG_URL`, on PostgreSQL (each test in its own schema). Offline: only
//! `terraform_data`, and state imported from Terraform state files.

#[cfg(feature = "postgres")]
mod common;

use std::io::Write;
use std::path::Path;
use std::process::{Command, Output, Stdio};

use serde_json::{json, Value};

// ─── Backends ────────────────────────────────────────────────────────────────

/// Where the state lives: the test's SQLite file, or its own PostgreSQL schema (dropped when
/// the test ends).
enum Db {
    Sqlite,
    #[cfg(feature = "postgres")]
    Pg {
        url: String,
        schema: String,
    },
}

impl Db {
    fn env(&self) -> Vec<(&'static str, String)> {
        match self {
            Db::Sqlite => Vec::new(),
            #[cfg(feature = "postgres")]
            Db::Pg { url, schema } => vec![
                ("OXID_DATABASE_URL", url.clone()),
                ("OXID_DATABASE_SCHEMA", schema.clone()),
            ],
        }
    }

    /// `sql`'s rows as JSON objects (text columns as strings).
    fn rows(&self, dir: &Path, sql: &str) -> Vec<Value> {
        match self {
            Db::Sqlite => {
                let conn = rusqlite::Connection::open(dir.join(".oxid/oxid.db")).unwrap();
                let mut stmt = conn.prepare(sql).unwrap();
                let names: Vec<String> = stmt.column_names().map(|n| n.to_string()).collect();
                let rows = stmt
                    .query_map([], |row| {
                        let mut obj = serde_json::Map::new();
                        for (i, name) in names.iter().enumerate() {
                            use rusqlite::types::ValueRef;
                            let v = match row.get_ref(i)? {
                                ValueRef::Null => Value::Null,
                                ValueRef::Integer(n) => json!(n),
                                ValueRef::Real(f) => json!(f),
                                ValueRef::Text(t) => json!(String::from_utf8_lossy(t)),
                                ValueRef::Blob(b) => json!(String::from_utf8_lossy(b)),
                            };
                            obj.insert(name.clone(), v);
                        }
                        Ok(Value::Object(obj))
                    })
                    .unwrap();
                rows.map(Result::unwrap).collect()
            }
            #[cfg(feature = "postgres")]
            Db::Pg { url, schema } => pg(async {
                use sqlx::Connection;
                let mut c = sqlx::PgConnection::connect(url).await.unwrap();
                sqlx::query(&format!("SET search_path TO {schema}"))
                    .execute(&mut c)
                    .await
                    .unwrap();
                let rows: Vec<String> =
                    sqlx::query_scalar(&format!("SELECT row_to_json(q)::text FROM ({sql}) q"))
                        .fetch_all(&mut c)
                        .await
                        .unwrap();
                rows.iter()
                    .map(|r| serde_json::from_str(r).unwrap())
                    .collect()
            }),
        }
    }

    fn exec(&self, dir: &Path, sql: &str) {
        match self {
            Db::Sqlite => {
                let conn = rusqlite::Connection::open(dir.join(".oxid/oxid.db")).unwrap();
                conn.execute_batch(sql).unwrap();
            }
            #[cfg(feature = "postgres")]
            Db::Pg { url, schema } => pg(async {
                use sqlx::Connection;
                let mut c = sqlx::PgConnection::connect(url).await.unwrap();
                sqlx::query(&format!("SET search_path TO {schema}"))
                    .execute(&mut c)
                    .await
                    .unwrap();
                sqlx::raw_sql(sql).execute(&mut c).await.unwrap();
            }),
        }
    }

    /// Whether the schema (PostgreSQL) or the database file (SQLite) exists.
    fn exists(&self, dir: &Path) -> bool {
        match self {
            Db::Sqlite => dir.join(".oxid/oxid.db").exists(),
            #[cfg(feature = "postgres")]
            Db::Pg { url, schema } => pg(async {
                let pool = sqlx::PgPool::connect(url).await.unwrap();
                sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS (SELECT 1 FROM information_schema.tables \
                     WHERE table_schema = $1)",
                )
                .bind(schema)
                .fetch_one(&pool)
                .await
                .unwrap()
            }),
        }
    }
}

#[cfg(feature = "postgres")]
impl Drop for Db {
    fn drop(&mut self) {
        if let Db::Pg { url, schema } = self {
            let (url, schema) = (url.clone(), schema.clone());
            pg(async move {
                // Never a panic here: this may run while a failed test unwinds.
                if let Ok(pool) = sqlx::PgPool::connect(&url).await {
                    let _ = sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
                        .execute(&pool)
                        .await;
                }
            });
        }
    }
}

#[cfg(feature = "postgres")]
fn pg<T>(f: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

/// A SQLite test, and its PostgreSQL twin in a schema of its own.
macro_rules! both {
    ($scenario:ident, $sqlite:ident, $postgres:ident) => {
        #[test]
        fn $sqlite() {
            $scenario(&Db::Sqlite);
        }

        #[cfg(feature = "postgres")]
        #[test]
        fn $postgres() {
            let Some(url) = common::pg_url() else {
                return;
            };
            let schema = format!("oxid_t_{}", uuid::Uuid::new_v4().simple());
            $scenario(&Db::Pg { url, schema });
        }
    };
}

// ─── Running oxid ────────────────────────────────────────────────────────────

/// `oxid` in `dir` on `db`, with `stdin` (none: closed) and the extra variables.
fn run(db: &Db, dir: &Path, args: &[&str], stdin: Option<&str>, env: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .env_remove("OXID_DATABASE_SCHEMA")
        .env_remove("OXID_TEST_FAULT")
        .env_remove("TF_CLI_ARGS")
        .env_remove("TF_WORKSPACE")
        .env_remove("OXID_WORKSPACE")
        // Debug builds: fewer PBKDF2 rounds for the passphrase keys of the encryption cases.
        .env("OXID_TEST_PBKDF2_ROUNDS", "1000")
        .envs(db.env())
        .envs(env.iter().copied())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .stdin(match stdin {
            Some(_) => Stdio::piped(),
            None => Stdio::null(),
        });
    let mut child = cmd.spawn().unwrap();
    if let Some(input) = stdin {
        let mut pipe = child.stdin.take().unwrap();
        // A command refused before it reads stdin closes the pipe first.
        if let Err(e) = pipe.write_all(input.as_bytes()) {
            assert_eq!(e.kind(), std::io::ErrorKind::BrokenPipe, "{e}");
        }
    }
    child.wait_with_output().unwrap()
}

fn oxid(db: &Db, dir: &Path, args: &[&str]) -> Output {
    run(db, dir, args, None, &[])
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

#[track_caller]
fn ok(o: Output) -> String {
    let t = text(&o);
    assert!(o.status.success(), "command failed ({}):\n{t}", o.status);
    t
}

#[track_caller]
fn fails(o: Output, needle: &str) -> String {
    let t = text(&o);
    assert!(!o.status.success(), "command succeeded:\n{t}");
    assert!(t.contains(needle), "expected {needle:?} in:\n{t}");
    t
}

fn project(config: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), config).unwrap();
    dir
}

/// A lock on `address` held by another (live, elsewhere) run.
fn hold_lock(db: &Db, dir: &Path, address: &str) {
    db.exec(
        dir,
        &format!(
            "INSERT INTO resource_locks (resource_address, workspace_id, locked_at, locked_by, \
             lock_id, operation, expires_at) SELECT '{address}', id, '2026-01-01T00:00:00Z', \
             'them@elsewhere pid=1 host=other id=x', 'l1', 'apply', '2999-01-01T00:00:00Z' \
             FROM workspaces"
        ),
    );
}

fn runs(db: &Db, dir: &Path, operation: &str) -> Vec<Value> {
    db.rows(
        dir,
        &format!(
            "SELECT status, error_code FROM runs WHERE operation = '{operation}' ORDER BY \
             started_at"
        ),
    )
}

fn history(db: &Db, dir: &Path, address: &str) -> Vec<String> {
    db.rows(
        dir,
        &format!(
            "SELECT action FROM resource_history WHERE address = '{address}' ORDER BY \
             captured_at, id"
        ),
    )
    .iter()
    .map(|r| r["action"].as_str().unwrap().to_string())
    .collect()
}

fn status(db: &Db, dir: &Path, address: &str) -> String {
    let rows = db.rows(
        dir,
        &format!("SELECT status FROM resources WHERE address = '{address}'"),
    );
    rows[0]["status"].as_str().unwrap().to_string()
}

const CONFIG: &str = r#"
resource "terraform_data" "a" {
  input = "x"
}
"#;

// ─── taint / untaint ─────────────────────────────────────────────────────────

fn taint_and_untaint(db: &Db) {
    let dir = project(CONFIG);
    let d = dir.path();
    ok(oxid(db, d, &["init"]));
    let o = fails(
        oxid(db, d, &["taint", "terraform_data.a"]),
        "No such resource",
    );
    assert!(
        o.contains("contains no resource instances whatsoever"),
        "{o}"
    );
    ok(oxid(db, d, &["apply", "-auto-approve"]));
    let updated = || {
        let sql = "SELECT updated_at::text AS u FROM resources";
        let sql = match db {
            Db::Sqlite => "SELECT updated_at AS u FROM resources",
            #[cfg(feature = "postgres")]
            Db::Pg { .. } => sql,
        };
        db.rows(d, sql)[0]["u"].as_str().unwrap().to_string()
    };
    let applied_at = updated();
    std::thread::sleep(std::time::Duration::from_millis(1100));

    let out = ok(oxid(db, d, &["taint", "terraform_data.a"]));
    assert_ne!(updated(), applied_at, "taint did not set updated_at");
    assert!(
        out.contains("Resource instance terraform_data.a has been marked as tainted."),
        "{out}"
    );
    assert_eq!(status(db, d, "terraform_data.a"), "tainted");
    let plan = ok(oxid(db, d, &["plan"]));
    assert!(
        plan.contains("is tainted, so it must be replaced"),
        "{plan}"
    );
    // Again: as tofu, a success, and nothing written.
    ok(oxid(db, d, &["taint", "terraform_data.a"]));
    assert_eq!(history(db, d, "terraform_data.a"), ["create", "taint"]);

    let out = ok(oxid(db, d, &["untaint", "terraform_data.a"]));
    assert!(out.contains("has been successfully untainted."), "{out}");
    assert_eq!(status(db, d, "terraform_data.a"), "created");
    fails(
        oxid(db, d, &["untaint", "terraform_data.a"]),
        "Resource instance terraform_data.a is not currently tainted, and so it cannot be \
         untainted.",
    );
    let plan = ok(oxid(db, d, &["plan"]));
    assert!(plan.contains("No changes"), "{plan}");
    assert_eq!(
        history(db, d, "terraform_data.a"),
        ["create", "taint", "untaint"]
    );
    for op in ["taint", "untaint"] {
        let r = runs(db, d, op);
        assert_eq!(r.len(), 1, "{op}: {r:?}");
        assert_eq!(r[0]["status"], "succeeded", "{op}");
    }
    // The history command shows both.
    let h = ok(oxid(db, d, &["history", "terraform_data.a"]));
    assert!(h.contains("taint") && h.contains("untaint"), "{h}");

    fails(
        oxid(db, d, &["taint", "terraform_data.zz"]),
        "There is no resource instance in the state with the address terraform_data.zz",
    );
    let o = ok(oxid(
        db,
        d,
        &["untaint", "-allow-missing", "terraform_data.zz"],
    ));
    assert!(o.contains("because -allow-missing was set"), "{o}");
    fails(
        oxid(db, d, &["taint", "data.terraform_data.x"]),
        "Resource instance data.terraform_data.x cannot be tainted",
    );
}
both!(
    taint_and_untaint,
    taint_and_untaint_sqlite,
    taint_and_untaint_postgres
);

/// A lock held by another run refuses taint (recorded); a lock lost before the write (the
/// fence) writes nothing.
fn taint_is_locked_and_fenced(db: &Db) {
    let dir = project(CONFIG);
    let d = dir.path();
    ok(oxid(db, d, &["init"]));
    ok(oxid(db, d, &["apply", "-auto-approve"]));
    hold_lock(db, d, "terraform_data.a");
    fails(oxid(db, d, &["taint", "terraform_data.a"]), "is locked by");
    let r = runs(db, d, "taint");
    assert_eq!(r.len(), 1, "{r:?}");
    assert_eq!(r[0]["status"], "refused");
    assert_eq!(r[0]["error_code"], "lock_held");
    db.exec(d, "DELETE FROM resource_locks");

    let fault = [("OXID_TEST_FAULT", "unlock-before-commit:taint")];
    let o = run(db, d, &["taint", "terraform_data.a"], None, &fault);
    fails(o, "nothing was written");
    assert_eq!(status(db, d, "terraform_data.a"), "created");
    assert_eq!(history(db, d, "terraform_data.a"), ["create"]);
    let r = runs(db, d, "taint");
    assert_eq!(r[1]["status"], "failed", "{r:?}");
    assert_eq!(r[1]["error_code"], "state_write_failed");
}
both!(
    taint_is_locked_and_fenced,
    taint_is_locked_and_fenced_sqlite,
    taint_is_locked_and_fenced_postgres
);

/// A refused taint or untaint (no such instance, not tainted, a data source, an operation a
/// dead run left unfinished there) writes no run and no history row; `-allow-missing`
/// succeeds; replace-provider refuses an unfinished operation too.
fn taint_refusals_write_nothing(db: &Db) {
    let dir = project(CONFIG);
    let d = dir.path();
    ok(oxid(db, d, &["init"]));
    ok(oxid(db, d, &["apply", "-auto-approve"]));
    let runs_now = || db.rows(d, "SELECT id FROM runs").len();
    let before = runs_now();
    fails(
        oxid(db, d, &["taint", "terraform_data.zz"]),
        "No such resource",
    );
    fails(oxid(db, d, &["untaint", "terraform_data.a"]), "not tainted");
    fails(oxid(db, d, &["untaint", "data.x.y"]), "cannot be untainted");
    let o = ok(oxid(
        db,
        d,
        &["taint", "-allow-missing", "terraform_data.zz"],
    ));
    assert!(o.contains("because -allow-missing was set"), "{o}");
    assert_eq!(runs_now(), before);
    assert_eq!(history(db, d, "terraform_data.a"), ["create"]);

    ok(oxid(db, d, &["taint", "terraform_data.a"]));
    db.exec(
        d,
        "INSERT INTO pending_ops (id, workspace_id, run_id, address, action, created_at) \
         SELECT 'p1', id, NULL, 'terraform_data.a', 'update', '2026-01-01T00:00:00Z' \
         FROM workspaces",
    );
    let refused = "Operations were started but never saved at terraform_data.a";
    fails(oxid(db, d, &["untaint", "terraform_data.a"]), refused);
    assert_eq!(status(db, d, "terraform_data.a"), "tainted");
    assert_eq!(history(db, d, "terraform_data.a"), ["create", "taint"]);
    let r = runs(db, d, "untaint");
    assert_eq!(r.len(), 1, "{r:?}");
    assert_eq!(r[0]["status"], "refused");
    assert_eq!(r[0]["error_code"], "pending_operations");
    let args = [
        "state",
        "replace-provider",
        "-auto-approve",
        "terraform.io/builtin/terraform",
        "example.com/x/terraform",
    ];
    fails(oxid(db, d, &args), refused);
    let r = runs(db, d, "state replace-provider");
    assert_eq!(r[0]["error_code"], "pending_operations", "{r:?}");
}
both!(
    taint_refusals_write_nothing,
    taint_refusals_write_nothing_sqlite,
    taint_refusals_write_nothing_postgres
);

// ─── state replace-provider ──────────────────────────────────────────────────

/// A Terraform state with `aws_vpc.main` (hashicorp/aws), `aws_vpc.west` (its `west` alias)
/// and `google_x.g` (hashicorp/google).
fn tfstate() -> String {
    let resource = |ty: &str, name: &str, provider: &str| {
        json!({
            "mode": "managed", "type": ty, "name": name, "provider": provider,
            "instances": [{"schema_version": 0, "attributes": {"id": name}, "sensitive_attributes": []}]
        })
    };
    let aws = "provider[\"registry.terraform.io/hashicorp/aws\"]";
    json!({
        "version": 4, "terraform_version": "1.11.5", "serial": 1, "lineage": "l", "outputs": {},
        "resources": [
            resource("aws_vpc", "main", aws),
            resource("aws_vpc", "west", &format!("{aws}.west")),
            resource("google_x", "g", "provider[\"registry.terraform.io/hashicorp/google\"]"),
        ]
    })
    .to_string()
}

fn providers(db: &Db, dir: &Path) -> Vec<(String, String)> {
    db.rows(
        dir,
        "SELECT address, provider_source FROM resources ORDER BY address",
    )
    .iter()
    .map(|r| {
        let s = |k: &str| r[k].as_str().unwrap().to_string();
        (s("address"), s("provider_source"))
    })
    .collect()
}

fn replace_provider(db: &Db) {
    let dir = project("");
    let d = dir.path();
    ok(oxid(db, d, &["init"]));
    ok(run(
        db,
        d,
        &["import", "tfstate", "-"],
        Some(&tfstate()),
        &[],
    ));
    let before = providers(db, d);
    assert_eq!(before.len(), 3, "{before:?}");

    let none = ok(oxid(
        db,
        d,
        &[
            "state",
            "replace-provider",
            "-auto-approve",
            "hashicorp/azurerm",
            "acme/azurerm",
        ],
    ));
    assert!(none.contains("No matching resources found."), "{none}");
    fails(
        oxid(db, d, &["state", "replace-provider", "a..b", "acme/aws"]),
        "Invalid provider address",
    );
    // No confirmation (stdin closed): nothing changes.
    let to = "registry.example.com/acme/aws";
    fails(
        oxid(db, d, &["state", "replace-provider", "hashicorp/aws", to]),
        "Cancelled replacing providers.",
    );
    assert_eq!(providers(db, d), before);

    // A held lock refuses it, recorded.
    hold_lock(db, d, "aws_vpc.west");
    let args = [
        "state",
        "replace-provider",
        "-auto-approve",
        "hashicorp/aws",
        to,
    ];
    fails(oxid(db, d, &args), "is locked by");
    let op = "state replace-provider";
    assert_eq!(runs(db, d, op)[0]["error_code"], "lock_held");
    db.exec(d, "DELETE FROM resource_locks");
    // A lost lock: nothing written.
    let fault = [(
        "OXID_TEST_FAULT",
        "unlock-before-commit:state replace-provider",
    )];
    fails(run(db, d, &args, None, &fault), "nothing was written");
    assert_eq!(providers(db, d), before);
    assert_eq!(runs(db, d, op)[1]["status"], "failed");

    let out = ok(run(db, d, &args, Some("yes\n"), &[]));
    assert!(out.contains("Changing 2 resources:"), "{out}");
    assert!(
        out.contains("Successfully replaced provider for 2 resources."),
        "{out}"
    );
    assert!(out.contains("required_providers must name"), "{out}");
    assert_eq!(
        providers(db, d),
        [
            ("aws_vpc.main".into(), format!("provider[\"{to}\"]")),
            ("aws_vpc.west".into(), format!("provider[\"{to}\"].west")),
            before[2].clone(),
        ]
    );
    assert_eq!(runs(db, d, op)[2]["status"], "succeeded");
    assert_eq!(
        history(db, d, "aws_vpc.west"),
        ["import", "replace-provider"]
    );
    let h = ok(oxid(db, d, &["history", "aws_vpc.west"]));
    assert!(
        h.contains(&format!(
            "provider: provider[\"registry.terraform.io/hashicorp/aws\"].west → provider[\"{to}\"].west"
        )),
        "{h}"
    );
    // With a prompt answered yes, back again.
    let back = ["state", "replace-provider", to, "hashicorp/aws"];
    ok(run(db, d, &back, Some("yes\n"), &[]));
    assert_eq!(providers(db, d), before);
}
both!(
    replace_provider,
    replace_provider_sqlite,
    replace_provider_postgres
);

// ─── state migrate ───────────────────────────────────────────────────────────

fn state_migrate(db: &Db) {
    let dir = project(CONFIG);
    let d = dir.path();
    let dry = ok(oxid(db, d, &["state", "migrate", "--dry-run"]));
    assert!(dry.contains("Would apply migration 1"), "{dry}");
    assert!(dry.contains("nothing was changed"), "{dry}");
    assert!(!db.exists(d), "a dry run created the database");
    let applied = ok(oxid(db, d, &["state", "migrate"]));
    assert!(applied.contains("Applied migration 1"), "{applied}");
    assert!(db.exists(d));
    for args in [
        &["state", "migrate"][..],
        &["state", "migrate", "--dry-run"],
    ] {
        let again = ok(oxid(db, d, args));
        assert!(again.contains("up to date"), "{args:?}: {again}");
    }
    // No run recorded; the next command works on the migrated database.
    assert!(db.rows(d, "SELECT id FROM runs").is_empty());
    ok(oxid(db, d, &["init"]));
    ok(oxid(db, d, &["apply", "-auto-approve"]));
}
both!(state_migrate, state_migrate_sqlite, state_migrate_postgres);

// ─── import tfstate - ────────────────────────────────────────────────────────

fn import_from_stdin(db: &Db) {
    let dir = project("");
    let d = dir.path();
    ok(oxid(db, d, &["init"]));
    fails(
        run(db, d, &["import", "tfstate", "-"], Some(""), &[]),
        "No state was given on standard input",
    );
    let encrypted =
        r#"{"serial":1,"lineage":"l","meta":{},"encrypted_data":"AAAA","encryption_version":"v0"}"#;
    fails(
        run(db, d, &["import", "tfstate", "-"], Some(encrypted), &[]),
        "encrypted",
    );
    assert!(providers(db, d).is_empty());
    let out = ok(run(
        db,
        d,
        &["import", "tfstate", "-"],
        Some(&tfstate()),
        &[],
    ));
    assert!(out.contains("Imported:"), "{out}");
    assert_eq!(providers(db, d).len(), 3);
}
both!(
    import_from_stdin,
    import_from_stdin_sqlite,
    import_from_stdin_postgres
);

// ─── encryption { enforced = true } ──────────────────────────────────────────

const ENFORCED: &str = r#"
terraform {
  encryption {
    key_provider "pbkdf2" "main" {
      passphrase = "correct-horse-battery-staple"
    }
    method "aes_gcm" "m" {
      keys = key_provider.pbkdf2.main
    }
    state {
      method   = method.aes_gcm.m
      enforced = true
    }
  }
}
resource "terraform_data" "a" {}
"#;

/// `sha512.tfstate`: state OpenTofu 1.11.5 encrypted with ENFORCED's key provider (see
/// tests/fixtures/encryption/generate.sh), the only Terraform state `enforced = true` reads,
/// as in tofu, which refuses plain state there. `sha512.plain.json`: the same state decrypted.
fn encryption_fixture(name: &str) -> String {
    std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/encryption")
            .join(name),
    )
    .unwrap()
}

fn tofu_encrypted_tfstate() -> String {
    encryption_fixture("sha512.tfstate")
}

/// With `enforced = true` and the block's own key, a workspace whose state is not encrypted yet
/// (imported before the block) refuses every write (`encryption_enforced`) until
/// `oxid state encryption enable`; read-only commands run.
#[test]
fn enforced_state_encryption_refuses_plain_writes() {
    let db = Db::Sqlite;
    let dir = project(CONFIG);
    let d = dir.path();
    ok(oxid(&db, d, &["init"]));
    ok(run(
        &db,
        d,
        &["import", "tfstate", "-"],
        Some(&encryption_fixture("sha512.plain.json")),
        &[],
    ));
    std::fs::write(d.join("main.tf"), ENFORCED).unwrap();
    let before = db.rows(
        d,
        "SELECT address, attributes_json FROM resources ORDER BY address",
    );
    // Imports read state tofu accepts under `enforced`: the same state, OpenTofu-encrypted.
    let state = tofu_encrypted_tfstate();
    let cases: [(&[&str], Option<&str>); 5] = [
        (&["taint", "terraform_data.a"], None),
        (&["state", "rm", "terraform_data.a"], None),
        (
            &["state", "mv", "terraform_data.a", "terraform_data.x"],
            None,
        ),
        (&["import", "tfstate", "-"], Some(state.as_str())),
        (&["sync", "--state-file", "x.tfstate"], None),
    ];
    std::fs::write(d.join("x.tfstate"), &state).unwrap();
    for (args, stdin) in cases {
        let o = run(&db, d, args, stdin, &[]);
        let t = fails(o, "is not encrypted yet");
        assert!(t.contains("oxid state encryption enable"), "{args:?}: {t}");
    }
    assert_eq!(
        db.rows(
            d,
            "SELECT address, attributes_json FROM resources ORDER BY address"
        ),
        before,
        "nothing written"
    );
    ok(oxid(&db, d, &["state", "list"]));
    ok(oxid(
        &db,
        d,
        &["state", "encryption", "enable", "-auto-approve"],
    ));
    ok(oxid(&db, d, &["state", "rm", "terraform_data.a"]));
}

/// With `enforced = true` and the block's own key, a new workspace is encrypted with it: apply,
/// `plan -out` and init's import run, and write only ciphertext and sealed plan files. A block
/// whose method encrypts nothing oxid can use is refused.
#[test]
fn enforced_encryption_with_a_key_encrypts_oxids_state() {
    let db = Db::Sqlite;
    let dir = project(ENFORCED);
    let d = dir.path();
    ok(oxid(&db, d, &["init"]));
    ok(oxid(&db, d, &["validate"]));
    ok(oxid(&db, d, &["apply", "-auto-approve"]));
    assert_eq!(db.rows(d, "SELECT kid FROM encryption_keys").len(), 1);
    // `plan { enforced = true }` too: plan files are sealed with the state's key.
    let plan = ENFORCED.replace(
        "state {",
        "plan {\n      method   = method.aes_gcm.m\n      enforced = true\n    }\n    state {",
    );
    std::fs::write(d.join("main.tf"), plan).unwrap();
    ok(oxid(&db, d, &["plan", "-out=p.bin"]));
    let file = std::fs::read_to_string(d.join("p.bin")).unwrap();
    assert!(
        file.starts_with("{\"format\":\"oxid-encrypted-1\""),
        "{file}"
    );
    // init imports a terraform.tfstate it finds, into an encrypted workspace. As in tofu, a
    // plain one is refused under `enforced`; OpenTofu-encrypted state is read.
    let fresh = project(ENFORCED);
    std::fs::write(fresh.path().join("terraform.tfstate"), tfstate()).unwrap();
    fails(
        oxid(&db, fresh.path(), &["init"]),
        "has no `unencrypted` method",
    );
    std::fs::write(
        fresh.path().join("terraform.tfstate"),
        tofu_encrypted_tfstate(),
    )
    .unwrap();
    ok(oxid(&db, fresh.path(), &["init"]));
    assert_eq!(
        db.rows(fresh.path(), "SELECT kid FROM encryption_keys")
            .len(),
        1
    );
    // `enforced` with a method that encrypts nothing: refused.
    let none = ENFORCED
        .replace(
            "method   = method.aes_gcm.m",
            "method   = method.unencrypted.u",
        )
        .replace(
            "method \"aes_gcm\" \"m\"",
            "method \"unencrypted\" \"u\" {}\n    method \"aes_gcm\" \"m\"",
        );
    let other = project(&none);
    let _ = oxid(&db, other.path(), &["init"]);
    fails(
        oxid(&db, other.path(), &["apply", "-auto-approve"]),
        "enforced = true",
    );
}

// ─── backend "local" with a non-literal path (L-11) ──────────────────────────

fn non_literal_local_path(db: &Db) {
    let dir = project(
        r#"
variable "p" {
  default = "terraform.tfstate"
}
terraform {
  backend "local" {
    path = var.p
  }
}
resource "terraform_data" "a" {}
"#,
    );
    let d = dir.path();
    // `terraform_data.b`, which the configuration no longer has.
    let state = json!({
        "version": 4, "terraform_version": "1.11.5", "serial": 1, "lineage": "l", "outputs": {},
        "resources": [{
            "mode": "managed", "type": "terraform_data", "name": "b",
            "provider": "provider[\"terraform.io/builtin/terraform\"]",
            "instances": [{"schema_version": 0, "sensitive_attributes": [], "attributes": {
                "id": "b", "input": null, "output": null, "triggers_replace": null
            }}]
        }]
    })
    .to_string();
    std::fs::write(d.join("terraform.tfstate"), &state).unwrap();
    let advice = "oxid does not evaluate backend settings";
    // init succeeds (a fresh project may have no state), with nothing imported.
    let o = ok(oxid(db, d, &["init"]));
    assert!(o.contains(advice), "{o}");
    assert!(
        o.contains("`tofu state pull | oxid import tfstate -`"),
        "{o}"
    );
    assert!(o.contains("--allow-empty-state"), "{o}");
    let o = fails(oxid(db, d, &["plan"]), advice);
    assert!(o.contains("--allow-empty-state"), "{o}");
    ok(oxid(db, d, &["plan", "--allow-empty-state"]));
    fails(oxid(db, d, &["import", "tfstate"]), advice);
    assert!(providers(db, d).is_empty());
    // Imported by hand, it plans.
    ok(run(db, d, &["import", "tfstate", "-"], Some(&state), &[]));
    let plan = ok(oxid(db, d, &["plan"]));
    assert!(plan.contains("terraform_data.a will be created"), "{plan}");
    assert!(
        plan.contains("terraform_data.b will be destroyed"),
        "{plan}"
    );
}
both!(
    non_literal_local_path,
    non_literal_local_path_sqlite,
    non_literal_local_path_postgres
);

/// #180: the plain-state check per caller. `sync` of plain state into a workspace whose
/// `state` target is enforced is refused as tofu refuses it; `terraform_remote_state` reading
/// plain state with a target of its own source (no `unencrypted` method) is refused too, and
/// nothing is written.
#[test]
fn plain_state_is_refused_by_sync_and_by_a_remote_state_source_target() {
    let db = Db::Sqlite;
    let dir = project(ENFORCED);
    let d = dir.path();
    ok(oxid(&db, d, &["init"]));
    ok(oxid(&db, d, &["apply", "-auto-approve"]));
    std::fs::write(d.join("x.tfstate"), tfstate()).unwrap();
    fails(
        oxid(&db, d, &["sync", "--state-file", "x.tfstate"]),
        "has no `unencrypted` method",
    );

    let remote = r#"
terraform {
  encryption {
    key_provider "pbkdf2" "main" {
      passphrase = "correct-horse-battery-staple"
    }
    method "aes_gcm" "m" {
      keys = key_provider.pbkdf2.main
    }
    remote_state_data_sources {
      remote_state_data_source "r" {
        method = method.aes_gcm.m
      }
    }
  }
}
data "terraform_remote_state" "r" {
  backend = "local"
  config = {
    path = "other.tfstate"
  }
}
"#;
    let dir = project(remote);
    let d = dir.path();
    std::fs::write(d.join("other.tfstate"), tfstate()).unwrap();
    ok(oxid(&db, d, &["init"]));
    fails(oxid(&db, d, &["plan"]), "has no `unencrypted` method");
}
