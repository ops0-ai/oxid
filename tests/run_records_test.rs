//! What `plan`, `apply` and `state recover` record (main.rs): a refused plan is a `refused`
//! run with its code (design 0007, 3 and 6.6), a failed apply keeps its errors in
//! `runs.error_message`, and recovering an object writes it unless the row already holds it
//! with the same status. On SQLite and, with `OXID_TEST_PG_URL`, on PostgreSQL (each test in
//! its own schema).

#[cfg(feature = "postgres")]
mod common;

use std::path::Path;
use std::process::{Command, Output, Stdio};

use serde_json::{json, Value};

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

    /// Run `sql` (one statement).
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

fn oxid(db: &Db, dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .env_remove("OXID_DATABASE_SCHEMA")
        .env_remove("OXID_TEST_FAULT")
        .env_remove("TF_CLI_ARGS")
        .env_remove("TF_WORKSPACE")
        .env_remove("OXID_WORKSPACE")
        .envs(db.env())
        .stdin(Stdio::null())
        .output()
        .unwrap()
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
fn fails(o: Output) -> String {
    let t = text(&o);
    assert!(!o.status.success(), "command succeeded:\n{t}");
    t
}

fn project(config: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), config).unwrap();
    dir
}

fn runs(db: &Db, dir: &Path, operation: &str) -> Vec<Value> {
    db.rows(
        dir,
        &format!(
            "SELECT status, error_code, error_message FROM runs WHERE operation = '{operation}' \
             ORDER BY started_at"
        ),
    )
}

/// An ephemeral resource with an instance (refused lazily as `unsupported` until 0.11.1) is
/// opened by `plan` and `apply`: a plan records no run, the apply a succeeded one.
fn lazy_refusal_is_a_refused_run(db: &Db) {
    let dir = project(
        "ephemeral \"random_password\" \"p\" {\n  count  = 1\n  length = 8\n}\nresource \"terraform_data\" \"a\" {}\n",
    );
    let d = dir.path();
    ok(oxid(db, d, &["init"]));
    for (args, operation) in [
        (&["plan"][..], "plan"),
        (&["apply", "-auto-approve"], "apply"),
    ] {
        let out = ok(oxid(db, d, args));
        assert!(
            out.contains("ephemeral.random_password.p[0]: Open complete"),
            "{out}"
        );
        let r = runs(db, d, operation);
        assert_eq!(
            r.len(),
            usize::from(operation == "apply"),
            "{operation}: {r:?}"
        );
        assert!(r.iter().all(|r| r["status"] == "succeeded"), "{r:?}");
    }
}
both!(
    lazy_refusal_is_a_refused_run,
    lazy_refusal_is_a_refused_run_sqlite,
    lazy_refusal_is_a_refused_run_postgres
);

const SECRET: &str = "s3cret-value-xyz";

/// A failed apply's run keeps each failed instance's error, the sensitive value it shows
/// masked.
fn failed_apply_keeps_its_errors(db: &Db) {
    let dir = project(&format!(
        r#"
variable "pw" {{
  type      = string
  sensitive = true
  default   = "{SECRET}"
}}
resource "terraform_data" "a" {{
  input = var.pw
  lifecycle {{
    postcondition {{
      condition     = self.id == "never"
      error_message = "the id is not the expected one for ${{nonsensitive(var.pw)}}"
    }}
  }}
}}
"#
    ));
    let d = dir.path();
    ok(oxid(db, d, &["init"]));
    let out = fails(oxid(db, d, &["apply", "-auto-approve"]));
    assert!(out.contains("the id is not the expected one"), "{out}");
    let r = runs(db, d, "apply");
    assert_eq!(r.len(), 1, "{r:?}");
    assert_eq!(r[0]["status"], "failed", "{r:?}");
    assert_eq!(r[0]["error_code"], "apply_failed", "{r:?}");
    let message = r[0]["error_message"].as_str().unwrap_or_default();
    assert!(message.contains("terraform_data.a"), "{r:?}");
    assert!(message.contains("the id is not the expected one"), "{r:?}");
    // The message showed the value: masked in the run.
    assert!(message.contains("(sensitive value)"), "{r:?}");
    assert!(!message.contains(SECRET), "{r:?}");
}
both!(
    failed_apply_keeps_its_errors,
    failed_apply_keeps_its_errors_sqlite,
    failed_apply_keeps_its_errors_postgres
);

/// An object recovered with another status than its row's is saved, even when its attributes
/// match; recovering it again, now the same, writes nothing.
fn recover_compares_the_status(db: &Db) {
    let dir = project("resource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\n");
    let d = dir.path();
    ok(oxid(db, d, &["init"]));
    ok(oxid(db, d, &["apply", "-auto-approve"]));
    ok(oxid(db, d, &["taint", "terraform_data.a"]));
    let row = &db.rows(
        d,
        "SELECT r.workspace_id, r.version, r.attributes_json, r.provider_source FROM resources r",
    )[0];
    // Text on SQLite, JSON on PostgreSQL, whose jsonb cannot hold the type wrapper's NUL (it
    // stores U+0001): as oxid writes an errored file, with the NUL.
    let attributes = match &row["attributes_json"] {
        Value::String(s) => s.clone(),
        v => v
            .to_string()
            .replace("\\u0001oxid:typed", "\\u0000oxid:typed"),
    };
    let attributes: Value = serde_json::from_str(&attributes).unwrap();
    let errored = json!({
        "format_version": 1,
        "oxid_version": "test",
        "run_id": null,
        "workspace": "default",
        "workspace_id": row["workspace_id"],
        "error": "injected",
        "objects": [{
            "address": "terraform_data.a",
            "write": "upsert",
            "action": "update",
            "resource_type": "terraform_data",
            "resource_name": "a",
            "provider_source": row["provider_source"],
            "status": "created",
            "attributes": attributes,
            "schema_version": 0,
            "expected_version": row["version"],
            "error": "injected"
        }]
    });
    std::fs::write(d.join("errored.json"), errored.to_string()).unwrap();
    let o = oxid(db, d, &["state", "recover", "errored.json"]);
    let out = ok(o);
    assert!(out.contains("Recovered 1 object change(s)"), "{out}");
    let status = &db.rows(d, "SELECT status FROM resources")[0]["status"];
    assert_eq!(status, "created");
    // The same object and status now: already saved, nothing written.
    let out = ok(oxid(db, d, &["state", "recover", "errored.json"]));
    assert!(out.contains("Recovered 0 object change(s)"), "{out}");
    // #168: only into the workspace the file names, which must be the selected one.
    ok(oxid(db, d, &["workspace", "new", "other"]));
    let out = fails(oxid(db, d, &["state", "recover", "errored.json"]));
    assert!(out.contains("not of the selected workspace"), "{out}");
}
both!(
    recover_compares_the_status,
    recover_compares_the_status_sqlite,
    recover_compares_the_status_postgres
);

/// The error diagnostics of the `-json` UI stream carry their code: `unsupported` for what
/// `plan -json` cannot read (a `terraform_remote_state` backend oxid does not read), `apply_failed` for an instance of `apply -json` that failed.
#[test]
fn ui_stream_error_diagnostics_carry_their_code() {
    let db = Db::Sqlite;
    let diagnostics = |o: &Output| -> Vec<Value> {
        String::from_utf8_lossy(&o.stdout)
            .lines()
            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            .filter(|l| l["type"] == "diagnostic" && l["diagnostic"]["severity"] == "error")
            .map(|l| l["diagnostic"].clone())
            .collect()
    };
    let dir = project(
        "data \"terraform_remote_state\" \"r\" {\n  backend = \"consul\"\n  config  = {}\n}\nresource \"terraform_data\" \"a\" {}\n",
    );
    let d = dir.path();
    ok(oxid(&db, d, &["init"]));
    let o = oxid(&db, d, &["plan", "-json"]);
    let errors = diagnostics(&o);
    assert_eq!(errors.len(), 1, "{}", text(&o));
    assert_eq!(errors[0]["code"], "unsupported", "{errors:?}");

    let dir = project(
        "resource \"terraform_data\" \"a\" {\n  lifecycle {\n    postcondition {\n      condition     = self.id == \"never\"\n      error_message = \"wrong id\"\n    }\n  }\n}\n",
    );
    let d = dir.path();
    ok(oxid(&db, d, &["init"]));
    let o = oxid(&db, d, &["apply", "-json", "-auto-approve"]);
    let errors = diagnostics(&o);
    assert!(!errors.is_empty(), "{}", text(&o));
    assert!(
        errors.iter().all(|e| e["code"] == "apply_failed"),
        "{errors:?}"
    );
    assert!(
        errors.iter().any(|e| e["address"] == "terraform_data.a"),
        "{errors:?}"
    );
}

/// Objects of the errored file marked `redacted` (an ephemeral value was removed from them)
/// are not recovered, nor is any other object at their address: recover names them, says how
/// to import each (with the extra steps for an address that has a row), keeps their pending
/// operations, and still recovers the other objects.
fn recover_skips_redacted_objects(db: &Db) {
    let dir = project(
        "resource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\nresource \"terraform_data\" \"b\" {}\n",
    );
    let d = dir.path();
    ok(oxid(db, d, &["init"]));
    ok(oxid(db, d, &["apply", "-auto-approve"]));
    ok(oxid(db, d, &["taint", "terraform_data.a"]));
    let row = &db.rows(
        d,
        "SELECT r.workspace_id, r.version, r.attributes_json, r.provider_source FROM resources r \
         WHERE r.address = 'terraform_data.a'",
    )[0];
    let ws = row["workspace_id"].as_str().unwrap();
    // The redacted objects' operations, as their run journaled them: `r` (no row) and `b`.
    for (id, address) in [("op1", "terraform_data.r"), ("op2", "terraform_data.b")] {
        db.exec(
            d,
            &format!(
                "INSERT INTO pending_ops (id, workspace_id, run_id, address, action, \
                 planned_json, created_at) VALUES ('{id}', '{ws}', NULL, '{address}', 'create', \
                 NULL, '2026-01-01T00:00:00Z')"
            ),
        );
    }
    // As in `recover_compares_the_status`: as oxid writes an errored file.
    let attributes = match &row["attributes_json"] {
        Value::String(s) => s.clone(),
        v => v
            .to_string()
            .replace("\\u0001oxid:typed", "\\u0000oxid:typed"),
    };
    let attributes: Value = serde_json::from_str(&attributes).unwrap();
    let redacted = |address: &str, name: &str| {
        json!({
            "address": address, "write": "none", "action": "create",
            "resource_type": "terraform_data", "resource_name": name,
            "provider_source": row["provider_source"], "status": "created",
            "error": "(ephemeral value removed)", "redacted": true
        })
    };
    let errored = json!({
        "format_version": 1,
        "oxid_version": "test",
        "run_id": null,
        "workspace": "default",
        "workspace_id": ws,
        "error": "injected",
        "objects": [
            // Another object at the redacted address first (one that would clear its
            // journal row), as the errored file sorts redacted objects last.
            {
                "address": "terraform_data.r", "write": "none", "action": "create",
                "resource_type": "terraform_data", "resource_name": "r",
                "provider_source": row["provider_source"], "status": "created",
                "error": "injected"
            },
            redacted("terraform_data.r", "r"),
            redacted("terraform_data.b", "b"),
            {
                "address": "terraform_data.a",
                "write": "upsert",
                "action": "update",
                "resource_type": "terraform_data",
                "resource_name": "a",
                "provider_source": row["provider_source"],
                "status": "created",
                "attributes": attributes,
                "schema_version": 0,
                "expected_version": row["version"],
                "error": "injected"
            }
        ]
    });
    std::fs::write(d.join("errored.json"), errored.to_string()).unwrap();
    let out = fails(oxid(db, d, &["state", "recover", "errored.json"]));
    assert!(out.contains("Recovered 1 object change(s)"), "{out}");
    assert!(
        out.contains(
            "Not recovered, as an ephemeral value was removed from them: terraform_data.r, \
             terraform_data.b."
        ),
        "{out}"
    );
    assert!(
        out.contains("Import each object: `oxid import resource ADDRESS ID` (terraform_data.r)"),
        "{out}"
    );
    assert!(
        out.contains("`oxid state pending clear ADDRESS`") && out.contains("(terraform_data.b)"),
        "{out}"
    );
    assert!(!out.contains("You can delete"), "{out}");
    // The other object was saved; the redacted ones' pending operations stay.
    let status = &db.rows(
        d,
        "SELECT status FROM resources WHERE address = 'terraform_data.a'",
    )[0]["status"];
    assert_eq!(status, "created");
    let pending = db.rows(d, "SELECT address FROM pending_ops ORDER BY address");
    assert_eq!(
        pending,
        [
            json!({"address": "terraform_data.b"}),
            json!({"address": "terraform_data.r"})
        ],
        "{pending:?}"
    );
    let rows = db.rows(
        d,
        "SELECT address FROM resources WHERE address = 'terraform_data.r'",
    );
    assert!(rows.is_empty(), "{rows:?}");
}
both!(
    recover_skips_redacted_objects,
    recover_skips_redacted_objects_sqlite,
    recover_skips_redacted_objects_postgres
);
