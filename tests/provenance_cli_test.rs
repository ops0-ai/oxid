//! Run provenance end to end (design 0006, 10.3, 10.4 and 10.5.6): the oxid binary under an
//! empty environment plus the variables each test sets, on SQLite and, with
//! `OXID_TEST_PG_URL`, on PostgreSQL (each test in its own schema). Offline: only
//! `terraform_data`.

#[allow(dead_code)]
mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};

const CANARY: &str = "CANARY-7f3a5d0e";
const TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

// ─── Backends ────────────────────────────────────────────────────────────────

/// Where the state lives: a test's SQLite file, or its own PostgreSQL schema (dropped when the
/// test ends, also on failure).
enum Db {
    Sqlite,
    #[cfg(feature = "postgres")]
    Pg {
        url: String,
        schema: String,
    },
}

impl Db {
    /// The variables that select it.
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

    fn is_pg(&self) -> bool {
        !matches!(self, Db::Sqlite)
    }

    /// `sql`'s rows as JSON objects, read directly (no `oxid query`: on PostgreSQL it needs a
    /// query role). The JSON columns come back as JSON.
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
                                ValueRef::Text(t) => {
                                    let s = String::from_utf8_lossy(t).into_owned();
                                    match name.as_str() {
                                        "provenance_json" | "cloud_identities" => {
                                            serde_json::from_str(&s).unwrap()
                                        }
                                        _ => json!(s),
                                    }
                                }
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

    /// Every byte the state holds: the SQLite files (with `-wal`), or every table of the schema
    /// as text.
    fn dump(&self, dir: &Path) -> Vec<u8> {
        match self {
            Db::Sqlite => {
                let mut all = Vec::new();
                for e in std::fs::read_dir(dir.join(".oxid")).unwrap().flatten() {
                    let name = e.file_name().to_string_lossy().into_owned();
                    if name.starts_with("oxid.db") {
                        // The plan key directory (`oxid.db.plan-keys`) holds no state.
                        if e.path().is_file() {
                            all.extend(std::fs::read(e.path()).unwrap());
                        }
                    }
                }
                all
            }
            #[cfg(feature = "postgres")]
            Db::Pg { url, schema } => pg(async {
                let pool = sqlx::PgPool::connect(url).await.unwrap();
                let tables: Vec<String> = sqlx::query_scalar(
                    "SELECT table_name::text FROM information_schema.tables
                     WHERE table_schema = $1 AND table_type = 'BASE TABLE'",
                )
                .bind(schema)
                .fetch_all(&pool)
                .await
                .unwrap();
                assert!(tables.iter().any(|t| t == "runs"), "{tables:?}");
                let mut all = Vec::new();
                for t in tables {
                    let rows: Vec<String> =
                        sqlx::query_scalar(&format!("SELECT t::text FROM {schema}.\"{t}\" t"))
                            .fetch_all(&pool)
                            .await
                            .unwrap();
                    for r in rows {
                        all.extend(r.into_bytes());
                        all.push(b'\n');
                    }
                }
                all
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

/// `f` on a runtime of its own (tests are synchronous).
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

const CONFIG: &str = r#"
variable "password" {
  type      = string
  sensitive = true
  default   = "unset"
}
resource "terraform_data" "a" {}
resource "terraform_data" "b" {}
"#;

/// [`CONFIG`] and one more resource, `terraform_data.c`: something new to apply. (No `input`:
/// on PostgreSQL a dynamic-typed value cannot be stored yet.)
fn with_c() -> String {
    format!("{CONFIG}resource \"terraform_data\" \"c\" {{}}\n")
}

/// A directory with `config` as main.tf, initialized against `db`.
fn project(db: &Db, config: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), config).unwrap();
    ok(&oxid(db, dir.path(), &["init"], &[]));
    dir
}

/// `oxid -c . -w .oxid <args>` with only `HOME`, `PATH`, `NO_COLOR`, the backend's variables
/// and `env` set.
fn command(db: &Db, dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(dir)
        .env_clear()
        .envs(common::system_env())
        .env("HOME", dir)
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("NO_COLOR", "1")
        .envs(db.env())
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .stdin(Stdio::null());
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd
}

fn oxid(db: &Db, dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    command(db, dir, args, env).output().unwrap()
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

#[track_caller]
fn ok(o: &Output) -> String {
    let t = text(o);
    assert!(o.status.success(), "oxid failed ({}):\n{t}", o.status);
    t
}

const APPLY: &[&str] = &["apply", "-auto-approve"];

/// The newest run of `operation`.
#[track_caller]
fn last_run(db: &Db, dir: &Path, operation: &str) -> Value {
    let rows = db.rows(
        dir,
        &format!("SELECT * FROM runs WHERE operation = '{operation}' ORDER BY started_at DESC, id"),
    );
    rows.into_iter()
        .next()
        .unwrap_or_else(|| panic!("no {operation} run"))
}

fn no_running_runs(db: &Db, dir: &Path) {
    let running = db.rows(dir, "SELECT id FROM runs WHERE status = 'running'");
    assert!(running.is_empty(), "{running:?}");
}

/// Copy `from` into the new directory `to`, recursively.
fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap().flatten() {
        let target = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &target);
        } else {
            std::fs::copy(e.path(), target).unwrap();
        }
    }
}

fn plan_file_sha256(path: &Path) -> String {
    let file: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    file["sha256"].as_str().unwrap().to_string()
}

// ─── 10.3 ────────────────────────────────────────────────────────────────────

/// 10.3.1: no markers and no tty: `unknown`; the actor is the OS user, by name or uid.
fn human_or_unknown(db: &Db) {
    let dir = project(db, CONFIG);
    let d = dir.path();
    ok(&oxid(db, d, APPLY, &[("USER", "alice")]));
    let run = last_run(db, d, "apply");
    assert_eq!(run["status"], "succeeded");
    assert_eq!(run["initiator_kind"], "unknown");
    assert_eq!(run["actor"], "alice");
    assert_eq!(run["actor_source"], "env:USER");
    assert_eq!(run["os_user"], "alice");
    let id = run["invocation_id"].as_str().unwrap();
    assert!(
        id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()),
        "{id}"
    );
    assert_eq!(run["oxid_version"], env!("CARGO_PKG_VERSION"));
    assert!(
        run["holder"].as_str().unwrap().starts_with("alice@"),
        "{run}"
    );

    // No USER or LOGNAME: the kernel's uid.
    #[cfg(unix)]
    {
        std::fs::write(d.join("main.tf"), with_c()).unwrap();
        ok(&oxid(db, d, APPLY, &[]));
        // SAFETY: geteuid has no preconditions.
        let uid = format!("uid:{}", unsafe { libc::geteuid() });
        let run = last_run(db, d, "apply");
        assert_eq!(run["actor"], uid.as_str());
        assert_eq!(run["os_user"], uid.as_str());
        assert_eq!(run["actor_source"], "os");
    }
}
both!(
    human_or_unknown,
    test_cli_human_or_unknown_sqlite,
    test_cli_human_or_unknown_postgres
);

/// 10.3.2: an agent's markers, `-reason` (the tofu spelling) and a request id.
fn agent_run(db: &Db) {
    let dir = project(db, CONFIG);
    let d = dir.path();
    let mut args = APPLY.to_vec();
    args.extend(["-reason", "rotate"]);
    ok(&oxid(
        db,
        d,
        &args,
        &[
            ("CLAUDECODE", "1"),
            ("AI_AGENT", "claude-code_2-1-296_agent"),
            ("CLAUDE_CODE_SESSION_ID", "s-1"),
            ("OXID_REQUEST_ID", "OPS-1"),
        ],
    ));
    let run = last_run(db, d, "apply");
    assert_eq!(run["initiator_kind"], "agent");
    assert_eq!(run["agent"], "claude-code_2-1-296_agent");
    assert_eq!(run["agent_session"], "s-1");
    assert_eq!(run["reason"], "rotate");
    let details = &run["provenance_json"];
    assert_eq!(details["sources"]["reason"], "flag:--reason");
    assert_eq!(details["sources"]["agent"], "env:AI_AGENT");
    assert_eq!(details["request_id"], "OPS-1");
}
both!(
    agent_run,
    test_cli_agent_run_sqlite,
    test_cli_agent_run_postgres
);

/// GitHub Actions variables of run `run_id` by `actor`, on a pull request or a push.
fn github(actor: &str, run_id: &str, pr: bool) -> Vec<(&'static str, String)> {
    let mut env = vec![
        ("GITHUB_ACTIONS", "true".to_string()),
        ("GITHUB_ACTOR", actor.to_string()),
        ("GITHUB_RUN_ID", run_id.to_string()),
        ("GITHUB_RUN_ATTEMPT", "1".to_string()),
        ("GITHUB_REPOSITORY", "o/r".to_string()),
        ("GITHUB_SERVER_URL", "https://github.com".to_string()),
    ];
    if pr {
        env.extend([
            ("GITHUB_EVENT_NAME", "pull_request".to_string()),
            ("GITHUB_SHA", "abc1234".to_string()),
            ("GITHUB_REF", "refs/pull/7/merge".to_string()),
        ]);
    } else {
        env.push(("GITHUB_EVENT_NAME", "push".to_string()));
    }
    env
}

fn refs<'a>(env: &'a [(&'static str, String)]) -> Vec<(&'static str, &'a str)> {
    env.iter().map(|(k, v)| (*k, v.as_str())).collect()
}

/// Section 8's "each apply with the plan it applied", in both dialects (less the JSON part).
const PLAN_JOIN: &str = "SELECT p.actor AS planned_by, p.ci_run_url AS plan_job, a.plan_sha256
    FROM runs a
    LEFT JOIN runs p ON p.workspace_id = a.workspace_id AND p.operation = 'plan'
                    AND p.plan_sha256 = a.plan_sha256
    WHERE a.operation = 'apply' AND a.plan_sha256 IS NOT NULL AND a.status <> 'refused'
    ORDER BY a.started_at DESC";

/// 10.3.3: a PR job plans in `A/`, a merge job applies the plan in `B/` (the same workspace):
/// the apply row names the merger, and joins to the plan row that names the PR author.
fn github_handoff(db: &Db) {
    let root = tempfile::tempdir().unwrap();
    let (a, b) = (root.path().join("A"), root.path().join("B"));
    std::fs::create_dir(&a).unwrap();
    std::fs::write(a.join("main.tf"), CONFIG).unwrap();
    ok(&oxid(db, &a, &["init"], &[]));
    let pr = github("pr-author", "100", true);
    ok(&oxid(db, &a, &["plan", "-out", "p.bin"], &refs(&pr)));
    copy_dir(&a, &b);

    let merge = github("merger", "200", false);
    ok(&oxid(db, &b, &["apply", "p.bin"], &refs(&merge)));
    let run = last_run(db, &b, "apply");
    assert_eq!(run["actor"], "merger");
    assert_eq!(run["actor_source"], "env:GITHUB_ACTOR");
    assert_eq!(run["initiator_kind"], "ci");
    assert_eq!(run["ci_system"], "github_actions");
    assert_eq!(
        run["ci_run_url"],
        "https://github.com/o/r/actions/runs/200/attempts/1"
    );
    let sha = plan_file_sha256(&b.join("p.bin"));
    assert_eq!(run["plan_sha256"], sha.as_str());
    let plan = &run["provenance_json"]["plan"];
    assert_eq!(plan["sha256"], sha.as_str());
    assert_eq!(plan["made_by"]["actor"], "pr-author");
    assert_eq!(plan["made_by"]["vcs_commit"], "abc1234");
    assert_eq!(run["provenance_json"]["sources"]["plan_sha256"], "plan");

    let joined = db.rows(&b, PLAN_JOIN);
    assert_eq!(joined.len(), 1, "{joined:?}");
    assert_eq!(joined[0]["planned_by"], "pr-author");
    assert_eq!(
        joined[0]["plan_job"],
        "https://github.com/o/r/actions/runs/100/attempts/1"
    );
    let plan_run = last_run(db, &b, "plan");
    assert_eq!(plan_run["status"], "succeeded");
    assert_eq!(plan_run["plan_sha256"], sha.as_str());
    assert_eq!(plan_run["provenance_json"]["ci"]["pr"], "7");

    // Who changed a resource: its history joins to the apply.
    let history = db.rows(
        &b,
        "SELECT r.operation, r.actor FROM resource_history h JOIN runs r ON r.id = h.run_id
         WHERE h.address = 'terraform_data.a'",
    );
    assert_eq!(
        history,
        vec![json!({"operation": "apply", "actor": "merger"})]
    );

    // Without GITHUB_SERVER_URL: no partial URL; the run id is still recorded.
    std::fs::write(b.join("main.tf"), with_c()).unwrap();
    let mut env = github("merger", "300", false);
    env.retain(|(k, _)| *k != "GITHUB_SERVER_URL");
    ok(&oxid(db, &b, APPLY, &refs(&env)));
    let run = last_run(db, &b, "apply");
    assert_eq!(run["ci_run_url"], Value::Null);
    assert_eq!(run["provenance_json"]["ci"]["run_id"], "300");
    assert_eq!(run["plan_sha256"], Value::Null);
}
both!(
    github_handoff,
    test_cli_github_plan_then_apply_sqlite,
    test_cli_github_plan_then_apply_postgres
);

/// A saved plan refused for other variable values, or another oxid version, still records the
/// plan it read, as a stale one does.
fn saved_plan_mismatch_records_the_plan(db: &Db) {
    let dir = project(db, CONFIG);
    let d = dir.path();
    let pr = github("pr-author", "100", true);
    ok(&oxid(
        db,
        d,
        &["plan", "-out", "p.bin", "-var", "password=x"],
        &refs(&pr),
    ));
    let sha = plan_file_sha256(&d.join("p.bin"));
    let o = oxid(db, d, &["apply", "p.bin"], &[]);
    assert!(!o.status.success(), "{}", text(&o));
    let run = last_run(db, d, "apply");
    assert_eq!(run["status"], "refused");
    assert_eq!(run["error_code"], "saved_plan_mismatch");
    assert_eq!(run["plan_sha256"], sha.as_str());
    let plan = &run["provenance_json"]["plan"];
    assert_eq!(plan["sha256"], sha.as_str());
    assert_eq!(plan["made_by"]["actor"], "pr-author");

    // Another oxid version's plan: its maker is not read, its digest is recorded.
    let mut file: Value = serde_json::from_slice(&std::fs::read(d.join("p.bin")).unwrap()).unwrap();
    let mut body: Value = serde_json::from_str(file["body"].as_str().unwrap()).unwrap();
    body["oxid_version"] = json!("0.0.1");
    let body = body.to_string();
    use sha2::Digest;
    let sha = hex::encode(sha2::Sha256::digest(body.as_bytes()));
    // MACed with the workspace's plan key, as the other version's own key would have.
    let key = match db {
        Db::Sqlite => {
            let keys = d.join(".oxid/oxid.db.plan-keys");
            let entry = std::fs::read_dir(keys).unwrap().flatten().next().unwrap();
            std::fs::read(entry.path()).unwrap()
        }
        _ => {
            let k = db.rows(d, "SELECT encode(key, 'hex') AS k FROM plan_keys");
            hex::decode(k[0]["k"].as_str().unwrap()).unwrap()
        }
    };
    use hmac::Mac;
    let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(&key).unwrap();
    mac.update(b"body\0");
    mac.update(body.as_bytes());
    file["body_mac"] = json!(hex::encode(mac.finalize().into_bytes()));
    file["body"] = json!(body);
    file["sha256"] = json!(sha);
    std::fs::write(d.join("old.bin"), file.to_string()).unwrap();
    let o = oxid(db, d, &["apply", "old.bin"], &[]);
    assert!(text(&o).contains("made by oxid 0.0.1"), "{}", text(&o));
    let run = last_run(db, d, "apply");
    assert_eq!(run["error_code"], "saved_plan_mismatch");
    assert_eq!(run["plan_sha256"], sha.as_str());
    assert_eq!(run["provenance_json"]["plan"], json!({ "sha256": sha }));
}
both!(
    saved_plan_mismatch_records_the_plan,
    test_cli_saved_plan_mismatch_records_the_plan_sqlite,
    test_cli_saved_plan_mismatch_records_the_plan_postgres
);

/// 10.3.4: the plan row is missing (on SQLite `B/` has the state from before the plan; on
/// PostgreSQL the row write failed): the apply still records the maker from the file.
fn plan_row_missing(db: &Db) {
    let root = tempfile::tempdir().unwrap();
    let (a, b) = (root.path().join("A"), root.path().join("B"));
    std::fs::create_dir(&a).unwrap();
    std::fs::write(a.join("main.tf"), CONFIG).unwrap();
    ok(&oxid(db, &a, &["init"], &[]));
    copy_dir(&a, &b);
    let mut pr = github("pr-author", "100", true);
    if db.is_pg() {
        pr.push(("OXID_TEST_FAULT", "fail-plan-run:plan".to_string()));
    }
    ok(&oxid(db, &a, &["plan", "-out", "p.bin"], &refs(&pr)));
    std::fs::copy(a.join("p.bin"), b.join("p.bin")).unwrap();
    // On SQLite the plan's key, made by that plan, lives beside A's database: B's copy of the
    // state is older than it, the key travels with the plan.
    let keys = ".oxid/oxid.db.plan-keys";
    if a.join(keys).exists() {
        copy_dir(&a.join(keys), &b.join(keys));
    }
    let merge = github("merger", "200", false);
    ok(&oxid(db, &b, &["apply", "p.bin"], &refs(&merge)));
    let joined = db.rows(&b, PLAN_JOIN);
    assert_eq!(joined.len(), 1, "{joined:?}");
    assert_eq!(joined[0]["planned_by"], Value::Null);
    let run = last_run(db, &b, "apply");
    assert_eq!(
        run["provenance_json"]["plan"]["made_by"]["actor"],
        "pr-author"
    );
}
both!(
    plan_row_missing,
    test_cli_plan_row_missing_sqlite,
    test_cli_plan_row_missing_postgres
);

/// 10.3.5: the plan run is best effort, written only by `plan -out`, and never counts as the
/// workspace having run.
fn plan_run_best_effort(db: &Db) {
    let dir = project(db, CONFIG);
    let d = dir.path();
    let o = oxid(
        db,
        d,
        &["plan", "-out", "p.bin"],
        &[("OXID_TEST_FAULT", "fail-plan-run:plan")],
    );
    let t = ok(&o);
    assert!(d.join("p.bin").is_file());
    let warnings: Vec<&str> = t.lines().filter(|l| l.contains("warning:")).collect();
    assert_eq!(warnings.len(), 1, "{t}");
    assert!(warnings[0].contains("its run was not recorded"), "{t}");
    ok(&oxid(db, d, &["plan"], &[]));
    assert!(db.rows(d, "SELECT id FROM runs").is_empty());

    // Terraform state next to a fresh workspace: a plan run does not make it "run".
    std::fs::write(d.join("terraform.tfstate"), "{}").unwrap();
    ok(&oxid(
        db,
        d,
        &["plan", "-out", "p.bin", "--allow-empty-state"],
        &[],
    ));
    assert_eq!(last_run(db, d, "plan")["status"], "succeeded");
    let o = oxid(db, d, &["plan"], &[]);
    assert!(!o.status.success());
    assert!(text(&o).contains("was never imported"), "{}", text(&o));
}
both!(
    plan_run_best_effort,
    test_cli_plan_run_best_effort_sqlite,
    test_cli_plan_run_best_effort_postgres
);

/// A plan row write that times out (another session locks `runs`) is one warning: sqlx's own
/// slow-statement line, which quotes the INSERT, is not shown.
#[cfg(feature = "postgres")]
#[test]
fn test_cli_slow_plan_run_is_one_warning_postgres() {
    let Some(url) = common::pg_url() else {
        return;
    };
    let schema = format!("oxid_t_{}", uuid::Uuid::new_v4().simple());
    let db = Db::Pg {
        url: url.clone(),
        schema: schema.clone(),
    };
    let dir = project(&db, CONFIG);
    let d = dir.path();
    let o = pg(async {
        use sqlx::Connection;
        let mut c = sqlx::PgConnection::connect(&url).await.unwrap();
        let mut tx = c.begin().await.unwrap();
        sqlx::query(&format!("LOCK TABLE {schema}.runs IN EXCLUSIVE MODE"))
            .execute(&mut *tx)
            .await
            .unwrap();
        let o = oxid(&db, d, &["plan", "-out", "p.bin"], &[]);
        tx.rollback().await.unwrap();
        o
    });
    let t = ok(&o);
    let stderr = String::from_utf8_lossy(&o.stderr);
    let lines: Vec<&str> = (stderr.lines())
        .filter(|l| !l.trim().is_empty() && !l.contains("Using PostgreSQL backend"))
        .collect();
    assert_eq!(lines.len(), 1, "{t}");
    assert!(lines[0].contains("recording its run did not finish"), "{t}");
}

/// A Terraform state holding `terraform_data.a`, as init imports it.
const TFSTATE: &str = r#"{"version":4,"terraform_version":"1.9.0","serial":1,"lineage":"l","outputs":{},"resources":[{"mode":"managed","type":"terraform_data","name":"a","provider":"provider[\"terraform.io/builtin/terraform\"]","instances":[{"schema_version":0,"attributes":{"id":"t1","input":null,"output":null,"triggers_replace":null},"sensitive_attributes":[]}]}]}"#;

/// 10.3.6: `state rm` and `import ADDR ID` are runs: their history joins to their actor; a held
/// lock records a refused run, and a failed commit a failed one.
fn state_rm_and_import(db: &Db) {
    let dir = project(db, CONFIG);
    let d = dir.path();
    let alice = [("USER", "alice")];
    ok(&oxid(db, d, &["import", "terraform_data.a", "t1"], &alice));
    let run = last_run(db, d, "import resource");
    assert_eq!(run["status"], "succeeded");
    ok(&oxid(db, d, &["state", "rm", "terraform_data.a"], &alice));
    let run = last_run(db, d, "state rm");
    assert_eq!(run["status"], "succeeded");
    assert_eq!(run["resources_succeeded"], 1);
    let history = db.rows(
        d,
        "SELECT h.action, r.operation, r.actor FROM resource_history h
         JOIN runs r ON r.id = h.run_id WHERE h.address = 'terraform_data.a'
         ORDER BY h.captured_at",
    );
    assert_eq!(
        history,
        vec![
            json!({"action": "import", "operation": "import resource", "actor": "alice"}),
            json!({"action": "delete", "operation": "state rm", "actor": "alice"}),
        ]
    );
    let unattributed = db.rows(d, "SELECT id FROM resource_history WHERE run_id IS NULL");
    assert!(unattributed.is_empty(), "{unattributed:?}");

    // Down to empty by hand: init no longer imports a terraform.tfstate here (3.4).
    std::fs::write(d.join("terraform.tfstate"), TFSTATE).unwrap();
    ok(&oxid(db, d, &["init"], &[]));
    assert!(db.rows(d, "SELECT address FROM resources").is_empty());
    // Where nothing ran, init does import it (SQLite: on PostgreSQL the control would share
    // this test's `default` workspace).
    if !db.is_pg() {
        let control = project(db, CONFIG);
        let c = control.path();
        std::fs::remove_dir_all(c.join(".oxid")).unwrap();
        std::fs::write(c.join("terraform.tfstate"), TFSTATE).unwrap();
        ok(&oxid(db, c, &["init"], &[]));
        let rows = db.rows(c, "SELECT address FROM resources");
        assert_eq!(rows, vec![json!({"address": "terraform_data.a"})]);
    }

    // A forced commit failure: the run ends failed.
    ok(&oxid(db, d, &["import", "terraform_data.a", "t1"], &alice));
    let o = oxid(
        db,
        d,
        &["state", "rm", "terraform_data.a"],
        &[("OXID_TEST_FAULT", "fail-run-commit:state rm")],
    );
    assert!(!o.status.success(), "{}", text(&o));
    let run = last_run(db, d, "state rm");
    assert_eq!(run["status"], "failed");
    assert_eq!(run["error_code"], "state_write_failed");
    no_running_runs(db, d);
    let o = oxid(
        db,
        d,
        &["import", "terraform_data.b", "t2"],
        &[("OXID_TEST_FAULT", "fail-run-commit:import resource")],
    );
    assert!(!o.status.success(), "{}", text(&o));
    let run = last_run(db, d, "import resource");
    assert_eq!(run["status"], "failed");
    assert_eq!(run["error_code"], "state_write_failed");
    no_running_runs(db, d);

    // A held lock: an apply of `c` pauses holding it while `state rm` is refused.
    ok(&oxid(db, d, APPLY, &[]));
    std::fs::write(d.join("main.tf"), with_c()).unwrap();
    let resume = d.join("resume");
    let pause = [
        ("OXID_TEST_FAULT", "pause-before-outputs:run"),
        ("OXID_TEST_PAUSE_FILE", resume.to_str().unwrap()),
    ];
    let apply = command(db, d, APPLY, &pause)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait_for(
        db,
        d,
        "SELECT r.address FROM resources r
         JOIN resource_locks l ON l.resource_address = r.address
         WHERE r.address = 'terraform_data.c'",
    );
    let o = oxid(db, d, &["state", "rm", "terraform_data.c"], &[]);
    std::fs::write(&resume, "").unwrap();
    assert!(!o.status.success(), "{}", text(&o));
    ok(&apply.wait_with_output().unwrap());
    let run = last_run(db, d, "state rm");
    assert_eq!(run["status"], "refused");
    assert_eq!(run["error_code"], "lock_held");
    no_running_runs(db, d);
}
both!(
    state_rm_and_import,
    test_cli_state_rm_and_import_runs_sqlite,
    test_cli_state_rm_and_import_runs_postgres
);

#[track_caller]
fn wait_for(db: &Db, dir: &Path, sql: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while db.rows(dir, sql).is_empty() {
        assert!(std::time::Instant::now() < deadline, "timed out on {sql}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// 10.3.7: `TRACEPARENT`'s trace id is recorded with OTEL off; an invalid one is ignored.
fn trace_id(db: &Db) {
    let dir = project(db, CONFIG);
    let d = dir.path();
    ok(&oxid(db, d, APPLY, &[("TRACEPARENT", TRACEPARENT)]));
    let run = last_run(db, d, "apply");
    assert_eq!(run["trace_id"], "4bf92f3577b34da6a3ce929d0e0e4736");
    assert_eq!(
        run["provenance_json"]["sources"]["trace_id"],
        "env:TRACEPARENT"
    );
    std::fs::write(d.join("main.tf"), with_c()).unwrap();
    ok(&oxid(db, d, APPLY, &[("TRACEPARENT", "garbage")]));
    assert_eq!(last_run(db, d, "apply")["trace_id"], Value::Null);
}
both!(
    trace_id,
    test_cli_trace_id_sqlite,
    test_cli_trace_id_postgres
);

/// 10.3.8: two stacks applied in parallel under one `TRACEPARENT`, against one PostgreSQL:
/// one trace, two invocations.
#[cfg(feature = "postgres")]
#[test]
fn test_cli_parallel_stacks_share_a_trace_postgres() {
    let Some(url) = common::pg_url() else {
        return;
    };
    let schema = format!("oxid_t_{}", uuid::Uuid::new_v4().simple());
    let db = Db::Pg { url, schema };
    let stacks: Vec<tempfile::TempDir> = ["one", "two"]
        .iter()
        .map(|name| {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join("main.tf"), CONFIG).unwrap();
            ok(&oxid(&db, dir.path(), &["init"], &[]));
            ok(&oxid(&db, dir.path(), &["workspace", "new", name], &[]));
            dir
        })
        .collect();
    let children: Vec<Child> = stacks
        .iter()
        .map(|s| {
            command(&db, s.path(), APPLY, &[("TRACEPARENT", TRACEPARENT)])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    for child in children {
        ok(&child.wait_with_output().unwrap());
    }
    let runs = db.rows(
        stacks[0].path(),
        "SELECT trace_id, invocation_id FROM runs WHERE operation = 'apply'",
    );
    assert_eq!(runs.len(), 2, "{runs:?}");
    assert_eq!(runs[0]["trace_id"], "4bf92f3577b34da6a3ce929d0e0e4736");
    assert_eq!(runs[0]["trace_id"], runs[1]["trace_id"]);
    assert_ne!(runs[0]["invocation_id"], runs[1]["invocation_id"]);
}

/// 10.3.9: an agent inside CI: `agent`, with the CI fields too; the actor is whoever
/// triggered the workflow.
fn agent_in_ci(db: &Db) {
    let dir = project(db, CONFIG);
    let d = dir.path();
    ok(&oxid(
        db,
        d,
        APPLY,
        &[
            ("GITHUB_ACTIONS", "true"),
            ("GITHUB_ACTOR", "copilot-swe-agent[bot]"),
            ("GITHUB_TRIGGERING_ACTOR", "alice"),
            ("OXID_AGENT_ID", "copilot"),
        ],
    ));
    let run = last_run(db, d, "apply");
    assert_eq!(run["initiator_kind"], "agent");
    assert_eq!(run["actor"], "alice");
    assert_eq!(run["actor_source"], "env:GITHUB_TRIGGERING_ACTOR");
    assert_eq!(run["ci_system"], "github_actions");
    assert_eq!(run["agent"], "copilot");
    assert_eq!(run["agent_id"], "copilot");
}
both!(
    agent_in_ci,
    test_cli_agent_in_ci_sqlite,
    test_cli_agent_in_ci_postgres
);

/// A secret-shaped `OXID_AGENT_ID` or `USER` is stored nowhere: not in the run, nor in the
/// holder its locks and run carry.
fn secret_agent_id(db: &Db) {
    let dir = project(db, CONFIG);
    let d = dir.path();
    let key = "AKIAABCDEFGHIJKLMNOP";
    let token = "ghp_abcdefghijklmnopqrstuvwxyz0123456789";
    ok(&oxid(
        db,
        d,
        APPLY,
        &[("OXID_AGENT_ID", key), ("USER", token)],
    ));
    let run = last_run(db, d, "apply");
    assert_eq!(run["agent_id"], Value::Null);
    assert_eq!(run["agent"], Value::Null);
    assert!(
        run["holder"].as_str().unwrap().starts_with("unknown@"),
        "{run}"
    );
    let dump = db.dump(d);
    for secret in [key, token] {
        assert!(
            !dump.windows(secret.len()).any(|w| w == secret.as_bytes()),
            "{secret} stored"
        );
    }
}
both!(
    secret_agent_id,
    test_cli_secret_agent_id_is_not_stored_sqlite,
    test_cli_secret_agent_id_is_not_stored_postgres
);

// ─── Test collector (a copy of tests/telemetry_test.rs's, answering 200) ─────

type Requests = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

struct Collector {
    port: u16,
    requests: Requests,
}

impl Collector {
    fn start() -> Collector {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let collector = Collector {
            port: listener.local_addr().unwrap().port(),
            requests: Arc::default(),
        };
        let requests = Arc::clone(&collector.requests);
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let requests = Arc::clone(&requests);
                std::thread::spawn(move || serve(stream, &requests));
            }
        });
        collector
    }

    fn env(&self) -> Vec<(&'static str, String)> {
        vec![
            ("OTEL_TRACES_EXPORTER", "otlp".to_string()),
            ("OTEL_LOGS_EXPORTER", "otlp".to_string()),
            (
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                format!("http://127.0.0.1:{}", self.port),
            ),
        ]
    }

    /// Every request body received so far, and its path.
    fn requests(&self) -> Vec<(String, Vec<u8>)> {
        self.requests.lock().unwrap().clone()
    }

    /// The names of the spans received.
    fn span_names(&self) -> Vec<String> {
        use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
        use prost014::Message;
        self.requests()
            .iter()
            .filter(|(path, _)| path == "/v1/traces")
            .flat_map(|(_, body)| {
                ExportTraceServiceRequest::decode(&body[..])
                    .unwrap()
                    .resource_spans
            })
            .flat_map(|r| r.scope_spans)
            .flat_map(|s| s.spans)
            .map(|s| s.name)
            .collect()
    }
}

/// HTTP/1.1 with `Content-Length` bodies, keep-alive; every request answered 200.
fn serve(stream: TcpStream, requests: &Mutex<Vec<(String, Vec<u8>)>>) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(60)));
    let mut writer = stream.try_clone().unwrap();
    let mut reader = BufReader::new(stream);
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let path = line
            .split_whitespace()
            .nth(1)
            .unwrap_or_default()
            .to_string();
        let mut length = 0;
        loop {
            let mut header = String::new();
            if reader.read_line(&mut header).unwrap_or(0) == 0 {
                return;
            }
            if header == "\r\n" {
                break;
            }
            if let Some((name, value)) = header.split_once(':') {
                if name.eq_ignore_ascii_case("content-length") {
                    length = value.trim().parse().unwrap_or(0);
                }
            }
        }
        let mut body = vec![0; length];
        if reader.read_exact(&mut body).is_err() {
            return;
        }
        requests.lock().unwrap().push((path, body));
        let reply = "HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
        if writer.write_all(reply.as_bytes()).is_err() {
            return;
        }
    }
}

// ─── 10.4 Canary secrets ─────────────────────────────────────────────────────

/// 10.4: secrets planted in the environment, flags and variables reach neither state, the log
/// file, the output, nor the collector.
fn canaries(db: &Db) {
    let dir = project(db, CONFIG);
    let d = dir.path();
    let collector = Collector::start();
    let log = d.join("oxid.log");
    let canary = |name: &str| format!("{CANARY}-{name}");
    let mut env: Vec<(&'static str, String)> = [
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "GITHUB_TOKEN",
        "ACTIONS_ID_TOKEN_REQUEST_TOKEN",
        "CI_JOB_TOKEN",
        "SPACELIFT_API_TOKEN",
        "CLAUDE_CODE_MESSAGING_TOKEN",
        "TF_VAR_password",
    ]
    .into_iter()
    .map(|name| (name, canary(name)))
    .collect();
    env.extend([
        // The value plan -out was made with: the saved plan is applied with it.
        (
            "TF_CLI_ARGS_apply",
            format!("-var password={}", canary("var")),
        ),
        (
            "OTEL_EXPORTER_OTLP_HEADERS",
            format!("authorization=Bearer {}", canary("headers")),
        ),
        ("OXID_REASON", "AKIAABCDEFGHIJKLMNOP".to_string()),
    ]);
    env.extend(collector.env());
    let env = refs(&env);
    let var = format!("password={}", canary("var"));
    let log_file = format!("--log-file={}", log.display());
    let mut outputs = Vec::new();
    for args in [
        &["plan", "-out", "p.bin", "-var", &var][..],
        &["apply", "p.bin"][..],
        &["destroy", "-auto-approve", "-var", &var][..],
    ] {
        let mut args = args.to_vec();
        args.push(&log_file);
        let o = oxid(db, d, &args, &env);
        outputs.push(ok(&o));
    }
    let run = last_run(db, d, "apply");
    assert_eq!(run["reason"], Value::Null);
    let rejected = &run["provenance_json"]["rejected"];
    assert_eq!(rejected, &json!(["reason"]), "{run}");

    let bodies: Vec<u8> = collector
        .requests()
        .into_iter()
        .flat_map(|(_, b)| b)
        .collect();
    assert!(!bodies.is_empty(), "nothing exported");
    let found = |name: &str, bytes: &[u8]| {
        for needle in [CANARY, "AKIAABCDEFGHIJKLMNOP"] {
            assert!(
                !bytes.windows(needle.len()).any(|w| w == needle.as_bytes()),
                "{needle} found in {name}"
            );
        }
    };
    found("the state", &db.dump(d));
    found("the log file", &std::fs::read(&log).unwrap());
    // The plan file holds variable values by design (it is 0600); not who made it.
    let file: Value = serde_json::from_slice(&std::fs::read(d.join("p.bin")).unwrap()).unwrap();
    let body: Value = serde_json::from_str(file["body"].as_str().unwrap()).unwrap();
    assert!(body["made_by"].is_object(), "{body}");
    found(
        "the plan file's made_by",
        body["made_by"].to_string().as_bytes(),
    );
    found("the output", outputs.concat().as_bytes());
    found("the exported telemetry", &bodies);
}
both!(
    canaries,
    test_cli_canaries_reach_nothing_sqlite,
    test_cli_canaries_reach_nothing_postgres
);

// ─── 10.5.6 Every exit path flushes the root span ───────────────────────────

/// `args` exits with `code`, and its root span reaches the collector.
#[track_caller]
fn exports_root(dir: &Path, args: &[&str], code: i32) {
    let collector = Collector::start();
    let env = collector.env();
    let o = oxid(&Db::Sqlite, dir, args, &refs(&env));
    assert_eq!(o.status.code(), Some(code), "{args:?}: {}", text(&o));
    // The marker that carries the status is never shown as an error.
    assert!(!text(&o).contains("exit status"), "{args:?}: {}", text(&o));
    let names = collector.span_names();
    assert!(names.iter().any(|n| n == "oxid"), "{args:?}: {names:?}");
}

#[test]
fn test_cli_exit_paths_export_the_root_span() {
    let db = Db::Sqlite;
    let dir = project(&db, CONFIG);
    let d = dir.path();
    exports_root(d, &["plan", "-detailed-exitcode"], 2);
    exports_root(d, &["plan", "-detailed-exitcode", "-json"], 2);
    // Configured, never applied: drift.
    exports_root(d, &["drift"], 2);
    std::fs::write(
        d.join("bad.tf"),
        "resource \"terraform_data\" \"c\" {\n  input = nope.x\n}\n",
    )
    .unwrap();
    exports_root(d, &["validate", "-json"], 1);
    exports_root(d, &["apply", "-auto-approve", "-json"], 1);
    std::fs::remove_file(d.join("bad.tf")).unwrap();
}

/// Ctrl-C during an apply: exit 130, and the root span is still exported.
#[cfg(unix)]
#[test]
fn test_cli_interrupted_apply_exports_the_root_span() {
    let db = Db::Sqlite;
    // Again, at most three times in all, while the flush was cut off at its 2 s cap: against a
    // collector that answers at once only a stalled host (CI, these tests run in parallel)
    // makes it that slow, which shows nothing about what oxid sends.
    for attempt in 1..=3 {
        let dir = project(&db, CONFIG);
        let d = dir.path();
        let collector = Collector::start();
        let resume = d.join("resume");
        let mut env = collector.env();
        env.push(("OXID_TEST_FAULT", "pause-before-outputs:run".to_string()));
        env.push(("OXID_TEST_PAUSE_FILE", resume.display().to_string()));
        let mut child = command(&db, d, APPLY, &refs(&env))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // Paused holding its locks, before the outputs: both rows saved, the run (which ends
        // after the outputs) still running.
        wait_for(
            &db,
            d,
            "SELECT id FROM runs WHERE status = 'running' AND (SELECT COUNT(*) FROM resources) = 2",
        );
        // SAFETY: signals the oxid process this test started.
        unsafe { libc::kill(child.id() as i32, libc::SIGINT) };
        // Resumed once the interrupt is seen.
        let mut stderr = BufReader::new(child.stderr.take().unwrap());
        let mut seen = String::new();
        while !seen.contains("Interrupt received") {
            let mut line = String::new();
            assert!(stderr.read_line(&mut line).unwrap() > 0, "{seen}");
            seen.push_str(&line);
        }
        std::fs::write(&resume, "").unwrap();
        stderr.read_to_string(&mut seen).unwrap();
        let o = child.wait_with_output().unwrap();
        assert_eq!(o.status.code(), Some(130), "{}{seen}", text(&o));
        if seen.contains("(timeout) failed") && attempt < 3 {
            continue;
        }
        let names = collector.span_names();
        assert!(names.iter().any(|n| n == "oxid"), "{names:?}\n{seen}");
        return;
    }
}

// ─── Section 8's queries, as documented ──────────────────────────────────────

/// docs/commands.md's queries run exactly as written (only the selected keys that do not vary,
/// timestamps aside, are compared), against rows holding what oxid stores: the cloud identity
/// is built by `provenance::cloud_identity` from the instance key `ProviderManager` gives.
#[tokio::test]
async fn test_documented_queries_run_on_sqlite() {
    use oxid::state::backend::StateBackend;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("oxid.db");
    let backend = oxid::state::sqlite::SqliteBackend::open(path.to_str().unwrap()).unwrap();
    backend.initialize().await.unwrap();
    let ws = backend.create_workspace("docs").await.unwrap();
    documented_rows(&backend, &ws, dir.path()).await;
    for (sql, expect) in documented_queries(false) {
        let out = oxid::state::query::execute_query(
            &backend,
            &sql,
            oxid::state::query::QueryFormat::Json,
        )
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:#}"));
        let rows: Vec<Value> = serde_json::from_str(&out).unwrap();
        check_rows(&sql, &rows, &expect);
    }
    // What the stored column holds, byte for byte, as docs/commands.md shows it.
    let conn = rusqlite::Connection::open(&path).unwrap();
    let stored: String = conn
        .query_row(
            "SELECT cloud_identities FROM runs WHERE operation = 'apply' AND status = 'succeeded'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(stored, DOCUMENTED_CLOUD_IDENTITIES);
}

/// docs/commands.md's `cloud_identities` example, as SQLite stores it.
const DOCUMENTED_CLOUD_IDENTITIES: &str = r#"[{"account":"123456789012","config":"registry.terraform.io/hashicorp/aws.west","principal":"arn:aws:iam::123456789012:role/deploy","provider":"registry.terraform.io/hashicorp/aws","region":"us-west-2","sources":{"account":"derived","principal":"config","region":"config"}}]"#;

#[cfg(feature = "postgres")]
#[test]
fn test_documented_queries_run_on_postgres() {
    use oxid::state::backend::StateBackend;
    let Some(url) = common::pg_url() else {
        return;
    };
    let schema = format!("oxid_t_{}", uuid::Uuid::new_v4().simple());
    // Dropped with its schema however the test ends.
    let db = Db::Pg {
        url: url.clone(),
        schema: schema.clone(),
    };
    let dir = tempfile::tempdir().unwrap();
    pg(async {
        let backend = oxid::state::postgres::PostgresBackend::connect(&url, &schema)
            .await
            .unwrap();
        backend.initialize().await.unwrap();
        let ws = backend.create_workspace("docs").await.unwrap();
        documented_rows(&backend, &ws, dir.path()).await;
    });
    for (sql, expect) in documented_queries(true) {
        check_rows(&sql, &db.rows(dir.path(), &sql), &expect);
    }
}

/// `rows` has one row per `expect` entry, each holding the entry's keys and values.
#[track_caller]
fn check_rows(sql: &str, rows: &[Value], expect: &[Value]) {
    assert_eq!(rows.len(), expect.len(), "{sql}: {rows:?}");
    for (row, want) in rows.iter().zip(expect) {
        for (k, v) in want.as_object().unwrap() {
            assert_eq!(&row[k], v, "{sql}: {k} in {row}");
        }
    }
}

/// A plan run and the apply of its plan, by different actors, with an AWS identity, and a
/// refused apply of the same plan.
async fn documented_rows(backend: &dyn oxid::state::backend::StateBackend, ws: &str, dir: &Path) {
    use oxid::state::models::{PlanMaker, RunProvenance};
    let pm = oxid::provider::manager::ProviderManager::new(dir.join("providers"));
    let instance = pm.instance_key("hashicorp/aws.west").unwrap();
    let config = json!({
        "region": "us-west-2",
        "assume_role": [{"role_arn": "arn:aws:iam::123456789012:role/deploy"}],
        "access_key": CANARY,
    });
    let identity = oxid::provenance::cloud_identity(
        &instance,
        oxid::provider::manager::instance_provider_source(&instance),
        &config,
        |_| None,
    );
    let plan = RunProvenance {
        holder: "h".into(),
        actor: Some("pr-author".into()),
        initiator_kind: Some("ci".into()),
        plan_sha256: Some("s1".into()),
        ..Default::default()
    };
    backend.record_plan_run(ws, &plan, 1).await.unwrap();
    let maker = PlanMaker {
        actor: Some("pr-author".into()),
        ..Default::default()
    };
    let apply = RunProvenance {
        holder: "h".into(),
        actor: Some("merger".into()),
        initiator_kind: Some("agent".into()),
        agent: Some("claude-code".into()),
        plan_sha256: Some("s1".into()),
        details: Some(json!({"v": 1, "plan": {"sha256": "s1", "made_by": maker}})),
        cloud_identities: Some(json!([identity.clone()])),
        ..Default::default()
    };
    let run = backend.start_run(ws, "apply", 1, &apply).await.unwrap();
    backend
        .complete_run(&run, "succeeded", 1, 0, None, None)
        .await
        .unwrap();
    // A refused apply of the same plan, with the same identity: the documented queries leave it
    // out.
    let refused = RunProvenance {
        holder: "h".into(),
        actor: Some("refused-applier".into()),
        plan_sha256: Some("s1".into()),
        cloud_identities: Some(json!([identity])),
        ..Default::default()
    };
    backend
        .record_refused_run(ws, "apply", &refused, "lock_held", "held")
        .await
        .unwrap();
}

/// docs/commands.md's queries, as written there, and the rows each returns over
/// [`documented_rows`].
fn documented_queries(postgres: bool) -> Vec<(String, Vec<Value>)> {
    let docs =
        std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/docs/commands.md")).unwrap();
    // The ```sql blocks of the run provenance section.
    let section = docs
        .split("#### Run provenance")
        .nth(1)
        .unwrap()
        .split("\n#### ")
        .next()
        .unwrap();
    let blocks: Vec<&str> = section
        .split("```sql\n")
        .skip(1)
        .map(|b| b.split("```").next().unwrap())
        .collect();
    assert_eq!(blocks.len(), 4, "{blocks:?}");
    // A block's statement for this dialect: the SQLite one, or the one after `-- PostgreSQL`
    // (the plan join's PostgreSQL form is the SQLite one with the JSON path swapped).
    let dialect = |block: &str| -> String {
        let block = match (postgres, block.split_once("-- PostgreSQL\n")) {
            (true, Some((_, pg))) => pg.to_string(),
            (_, Some((sqlite, _))) => sqlite.to_string(),
            (_, None) => block.to_string(),
        };
        let mut sql: String = block
            .lines()
            .filter(|l| !l.trim_start().starts_with("--"))
            .collect::<Vec<_>>()
            .join("\n");
        sql = sql.trim_end().trim_end_matches(';').to_string();
        if postgres {
            sql = sql.replace(
                "json_extract(a.provenance_json, '$.plan.made_by.actor')",
                "a.provenance_json->'plan'->'made_by'->>'actor'",
            );
        }
        sql
    };
    let accounts = match postgres {
        true => json!({
            "operation": "apply", "actor": "merger",
            "principal": "arn:aws:iam::123456789012:role/deploy",
            "config": "registry.terraform.io/hashicorp/aws.west"
        }),
        false => json!({
            "operation": "apply", "actor": "merger",
            "principal": "arn:aws:iam::123456789012:role/deploy"
        }),
    };
    vec![
        // Who changed a resource: no history in these rows, but it runs.
        (dialect(blocks[0]), vec![]),
        (
            dialect(blocks[1]),
            vec![json!({"operation": "apply", "agent": "claude-code", "actor": "merger"})],
        ),
        (
            dialect(blocks[2]),
            vec![json!({
                "applied_by": "merger", "planned_by": "pr-author",
                "planned_by_per_file": "pr-author", "plan_sha256": "s1"
            })],
        ),
        (dialect(blocks[3]), vec![accounts]),
    ]
}
