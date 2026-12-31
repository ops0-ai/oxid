//! Database-enforced writes on PostgreSQL (design 0008, section 22): the
//! bypass matrix of 22.15, each claim tried with raw SQL as each kind of login (a writer in
//! scope, a writer out of scope, the query role, a login with no grants, the owner), the
//! backend's whole write path as a scoped writer, and end to end with the oxid binary.
//! PostgreSQL only: skipped without `OXID_TEST_PG_URL`, which must log in as a superuser (roles
//! are created and dropped per test). Each test has its own schema and roles.

#![cfg(feature = "postgres")]

mod common;

use oxid::state::backend::StateBackend;
use oxid::state::error::{Refused, StateError};
use oxid::state::lock::process_holder;
use oxid::state::models::{
    BatchWrite, ChangeCommit, JournalClear, Move, PendingOp, Pin, ResourceState, RowWrite,
    RunProvenance,
};
use oxid::state::postgres::roles::{owner_role_name, writers_role_name, ScopeSpec};
use oxid::state::postgres::PostgresBackend;
use serde_json::{json, Value};
use sqlx::PgPool;
use std::path::Path;
use std::process::{Command, Output, Stdio};

/// The test logins' password: random per test process, so no credential lives in the source.
fn pw() -> String {
    static PW: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    PW.get_or_init(|| uuid::Uuid::new_v4().simple().to_string())
        .clone()
}

// ─── Harness ───

/// One test at a time: each makes several logins with pools of their own (the server's
/// connection limit), and role DDL of concurrent tests can collide ("tuple concurrently
/// updated").
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// A pool of a few connections (tests make many logins).
async fn small_pool(url: &str) -> PgPool {
    sqlx::postgres::PgPoolOptions::new()
        .max_connections(3)
        .connect(url)
        .await
        .unwrap()
}

struct Env {
    _serial: tokio::sync::MutexGuard<'static, ()>,
    url: String,
    schema: String,
    tag: String,
    database: String,
    admin: PostgresBackend,
    roles: std::sync::Mutex<Vec<String>>,
}

struct Writer {
    role: String,
    backend: PostgresBackend,
    pool: PgPool,
}

fn url_as(url: &str, user: &str, password: &str) -> String {
    let (scheme, rest) = url.split_once("://").unwrap();
    let host = rest.rsplit_once('@').map_or(rest, |(_, h)| h);
    format!("{scheme}://{user}:{password}@{host}")
}

fn with_path(url: &str, schema: &str) -> String {
    let sep = if url.contains('?') { "&" } else { "?" };
    format!("{url}{sep}options=-c search_path%3D{schema}")
}

impl Env {
    /// A schema with oxid's tables at the latest version; `setup-roles` not run yet.
    async fn new() -> Option<Env> {
        let url = common::pg_url()?;
        let serial = SERIAL.lock().await;
        let tag = format!("g{}", &uuid::Uuid::new_v4().simple().to_string()[..10]);
        let schema = format!("oxid_{tag}");
        let admin = PostgresBackend::connect(&url, &schema).await.unwrap();
        admin.initialize().await.unwrap();
        let pool = PgPool::connect(&url).await.unwrap();
        let database: String = sqlx::query_scalar("SELECT current_database()::text")
            .fetch_one(&pool)
            .await
            .unwrap();
        Some(Env {
            _serial: serial,
            url,
            schema,
            tag,
            database,
            admin,
            roles: Default::default(),
        })
    }

    async fn enforce(&self) {
        self.admin.setup_roles().await.unwrap();
    }

    fn owner(&self) -> String {
        owner_role_name(&self.database, &self.schema)
    }

    fn writers(&self) -> String {
        writers_role_name(&self.database, &self.schema)
    }

    fn role(&self, name: &str) -> String {
        format!("{}_{name}", self.tag)
    }

    /// A writer login `name` with one scope.
    async fn writer(&self, name: &str, spec: ScopeSpec) -> Writer {
        let role = self.role(name);
        let password = pw();
        self.roles.lock().unwrap().push(role.clone());
        self.admin
            .grant_writer(&role, &spec, Some(&password), false)
            .await
            .unwrap();
        self.login(&role, &password).await
    }

    /// A login with no grants at all.
    async fn nobody(&self) -> Writer {
        let role = self.role("nobody");
        let password = pw();
        self.roles.lock().unwrap().push(role.clone());
        self.exec(&format!("CREATE ROLE {role} LOGIN PASSWORD '{password}'"))
            .await;
        self.login(&role, &password).await
    }

    async fn login(&self, role: &str, password: &str) -> Writer {
        let url = url_as(&self.url, role, password);
        let backend = PostgresBackend::connect(&url, &self.schema).await.unwrap();
        let pool = small_pool(&with_path(&url, &self.schema)).await;
        Writer {
            role: role.to_string(),
            backend,
            pool,
        }
    }

    async fn super_pool(&self) -> PgPool {
        small_pool(&with_path(&self.url, &self.schema)).await
    }

    async fn exec(&self, sql: &str) {
        let pool = self.super_pool().await;
        sqlx::raw_sql(sql).execute(&pool).await.unwrap();
    }

    async fn rows(&self, sql: &str) -> Vec<Value> {
        rows(&self.super_pool().await, sql).await
    }

    fn f(&self, name: &str) -> String {
        format!("{}.{name}", self.schema)
    }

    async fn drop(self) {
        let pool = PgPool::connect(&self.url).await.unwrap();
        for s in [format!("{}_redacted", self.schema), self.schema.clone()] {
            sqlx::query(&format!("DROP SCHEMA IF EXISTS {s} CASCADE"))
                .execute(&pool)
                .await
                .unwrap();
        }
        let mut roles = std::mem::take(&mut *self.roles.lock().unwrap());
        roles.extend([
            oxid::state::postgres::query_role_name(&self.database, &self.schema),
            self.writers(),
            self.owner(),
        ]);
        for role in roles {
            let exists: bool =
                sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)")
                    .bind(&role)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            if exists {
                for sql in [
                    format!("DROP OWNED BY {role} CASCADE"),
                    format!("DROP ROLE {role}"),
                ] {
                    sqlx::query(&sql).execute(&pool).await.unwrap();
                }
            }
        }
    }
}

/// `sql` as one statement: "ok", or its SQLSTATE.
async fn sql(pool: &PgPool, q: &str) -> String {
    match sqlx::raw_sql(q).execute(pool).await {
        Ok(_) => "ok".into(),
        Err(e) => e
            .as_database_error()
            .and_then(|d| d.code())
            .map(|c| c.into_owned())
            .unwrap_or_else(|| format!("{e}")),
    }
}

async fn rows(pool: &PgPool, q: &str) -> Vec<Value> {
    sqlx::query_scalar(&format!("SELECT to_jsonb(t) FROM ({q}) AS t"))
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn scalar(pool: &PgPool, q: &str) -> Value {
    rows(pool, &format!("SELECT ({q}) AS v"))
        .await
        .remove(0)
        .get("v")
        .cloned()
        .unwrap()
}

/// `v` as a SQL literal of type jsonb.
fn lit(v: &Value) -> String {
    format!("'{}'::jsonb", v.to_string().replace('\'', "''"))
}

fn module(spec_module: &str, workspace: &str) -> ScopeSpec {
    ScopeSpec {
        workspace: Some(workspace.into()),
        module: Some(spec_module.into()),
        ..Default::default()
    }
}

fn whole(workspace: &str, pin: bool) -> ScopeSpec {
    ScopeSpec {
        workspace: Some(workspace.into()),
        pin,
        ..Default::default()
    }
}

fn prov() -> RunProvenance {
    RunProvenance {
        holder: process_holder().to_string(),
        ..Default::default()
    }
}

fn row(ws: &str, address: &str) -> ResourceState {
    let a = oxid::config::address::Address::parse(address).unwrap();
    let mut r = ResourceState::new(ws, &a.type_, &a.name, address);
    r.index_key = a.key.map(|k| k.stored());
    r.status = "created".into();
    r.attributes_json = json!({"id": address}).to_string();
    r
}

/// A row as an `oxid_commit` upsert op.
fn upsert(r: &ResourceState, expected: Value) -> Value {
    json!({"op": "change", "address": r.address, "write": "upsert", "expected": expected,
           "history_action": "update", "row": {
        "id": r.id, "workspace_id": r.workspace_id, "module_path": r.module_path,
        "resource_type": r.resource_type, "resource_name": r.resource_name,
        "resource_mode": r.resource_mode, "provider_source": "", "address": r.address,
        "status": "created", "attributes_json": {"id": "forged"}, "sensitive_attrs": [],
        "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z",
        "skip_destroy": false}})
}

fn code(e: &anyhow::Error) -> &'static str {
    oxid::agent::codes::resolve(e)
}

const A: &str = "module.team_a.terraform_data.x";
const B: &str = "module.team_b.terraform_data.y";

/// Workspaces `prod` (with a team A and a team B row) and `dev`; the writers of the matrix.
struct Matrix {
    env: Env,
    prod: String,
    dev: String,
    w_star: Writer,
    w_all: Writer,
    w_a: Writer,
    w_b: Writer,
    w_pin: Writer,
    w_type: Writer,
    nobody: Writer,
}

impl Matrix {
    async fn new() -> Option<Matrix> {
        let env = Env::new().await?;
        let prod = env.admin.create_workspace("prod").await.unwrap();
        let dev = env.admin.create_workspace("dev").await.unwrap();
        for (ws, address) in [(&prod, A), (&prod, B), (&dev, A)] {
            env.admin.upsert(&row(ws, address)).await.unwrap();
        }
        env.enforce().await;
        let w_star = env.writer("w_star", whole("*", true)).await;
        let w_all = env.writer("w_all", whole("prod", false)).await;
        let w_a = env.writer("w_a", module("module.team_a", "prod")).await;
        let w_b = env.writer("w_b", module("module.team_b", "prod")).await;
        let w_pin = env.writer("w_pin", whole("prod", true)).await;
        let types = ScopeSpec {
            workspace: Some("prod".into()),
            type_glob: Some("aws_s3_*".into()),
            ..Default::default()
        };
        let w_type = env.writer("w_type", types).await;
        let nobody = env.nobody().await;
        Some(Matrix {
            env,
            prod,
            dev,
            w_star,
            w_all,
            w_a,
            w_b,
            w_pin,
            w_type,
            nobody,
        })
    }

    /// A running run of `w` with `holder`, begun with raw SQL.
    async fn run(&self, w: &Writer, holder: &str) -> String {
        let id = uuid::Uuid::new_v4().to_string();
        let run = json!({"id": id, "status": "running", "operation": "apply", "holder": holder});
        let q = format!(
            "SELECT {}('{}', {})",
            self.env.f("oxid_begin_run"),
            self.prod,
            lit(&run)
        );
        assert_eq!(sql(&w.pool, &q).await, "ok", "{q}");
        id
    }

    /// Locks `addresses` for `w` with `holder`; their ids.
    async fn lock(&self, w: &Writer, holder: &str, addresses: &[&str]) -> Vec<String> {
        let list = addresses
            .iter()
            .map(|a| format!("'{}'", a.replace('\'', "''")))
            .collect::<Vec<_>>()
            .join(",");
        rows(
            &w.pool,
            &format!(
                "SELECT lock_id FROM {}('{}', ARRAY[{list}]::text[], '{holder}', 'run', 300, NULL)",
                self.env.f("oxid_lock"),
                self.prod
            ),
        )
        .await
        .into_iter()
        .map(|r| r["lock_id"].as_str().unwrap().to_string())
        .collect()
    }

    async fn commit(&self, w: &Writer, run: Option<&str>, holder: &str, ops: Value) -> String {
        let run = run.map_or("NULL".to_string(), |r| format!("'{r}'"));
        sql(
            &w.pool,
            &format!(
                "SELECT {}('{}', {run}, '{holder}', false, {})",
                self.env.f("oxid_commit"),
                self.prod,
                lit(&ops)
            ),
        )
        .await
    }

    /// The `prod` rows, their history and journal, as a fingerprint.
    async fn snapshot(&self) -> Vec<Value> {
        let mut out = Vec::new();
        for t in [
            "resources",
            "resource_history",
            "pending_ops",
            "resource_outputs",
            "workspaces",
            "resource_dependencies",
        ] {
            out.extend(
                self.env
                    .rows(&format!("SELECT '{t}' AS tbl, x.* FROM {t} x"))
                    .await,
            );
        }
        out.sort_by_key(|v| v.to_string());
        out
    }

    async fn drop(self) {
        self.env.drop().await;
    }
}

// ─── The bypass matrix (design 0008, 22.15) ───

/// Rows 1 and 2: no login but the owner has any write privilege on any oxid table, every raw
/// write fails 42501 and changes nothing, and none can create objects, change the functions or
/// become the owner.
#[tokio::test]
async fn raw_sql_writes_and_ddl_are_refused() {
    let Some(m) = Matrix::new().await else { return };
    let q = m.env.admin.query_role().to_string();
    m.env.admin.setup_query_role(None).await.unwrap();
    let tables: Vec<String> = rows(
        &m.env.super_pool().await,
        &format!(
            "SELECT relname::text AS name FROM pg_class WHERE relnamespace = '{}'::regnamespace AND relkind = 'r' ORDER BY 1",
            m.env.schema
        ),
    )
    .await
    .into_iter()
    .map(|r| r["name"].as_str().unwrap().to_string())
    .collect();
    assert!(tables.len() >= 13, "{tables:?}");
    let version: i64 = scalar(
        &m.env.super_pool().await,
        "current_setting('server_version_num')::int",
    )
    .await
    .as_i64()
    .unwrap();
    let mut privileges = vec![
        "INSERT",
        "UPDATE",
        "DELETE",
        "TRUNCATE",
        "REFERENCES",
        "TRIGGER",
    ];
    if version >= 170000 {
        privileges.push("MAINTAIN");
    }
    let before = m.snapshot().await;
    let s = &m.env.schema;
    for role in [
        &m.w_star.role,
        &m.w_all.role,
        &m.w_a.role,
        &m.w_b.role,
        &m.w_pin.role,
        &m.nobody.role,
        &q,
        &m.env.writers(),
    ] {
        for t in &tables {
            for p in &privileges {
                let held = scalar(
                    &m.env.super_pool().await,
                    &format!("has_table_privilege('{role}', '{s}.{t}', '{p}')"),
                )
                .await;
                assert_eq!(held, json!(false), "{role} {p} {t}");
            }
        }
    }
    for w in [&m.w_star, &m.w_a, &m.nobody] {
        for t in &tables {
            for stmt in [
                format!("INSERT INTO {s}.{t} DEFAULT VALUES"),
                format!("DELETE FROM {s}.{t}"),
                format!("TRUNCATE {s}.{t}"),
                format!(
                    "UPDATE {s}.{t} SET {c} = {c}",
                    c = first_column(&m.env, t).await
                ),
            ] {
                assert_eq!(sql(&w.pool, &stmt).await, "42501", "{} {stmt}", w.role);
            }
        }
        // The three end-to-end cases.
        for stmt in [
            format!("DELETE FROM {s}.resources"),
            format!("UPDATE {s}.resource_history SET action = 'x'"),
            format!("INSERT INTO {s}.runs (id, workspace_id, started_at, operation) VALUES ('r', 'w', now(), 'apply')"),
        ] {
            assert_eq!(sql(&w.pool, &stmt).await, "42501", "{} {stmt}", w.role);
        }
        // Row 2: DDL, the functions, the owner role.
        let owner = m.env.owner();
        for stmt in [
            format!("CREATE TABLE {s}.planted (x int)"),
            format!("CREATE FUNCTION {s}.oxid__unscoped(x int) RETURNS boolean LANGUAGE sql AS 'SELECT true'"),
            format!("CREATE OR REPLACE FUNCTION {s}.oxid__unscoped() RETURNS boolean LANGUAGE sql AS 'SELECT true'"),
            format!("ALTER FUNCTION {s}.oxid__unscoped() OWNER TO {}", w.role),
            format!("ALTER FUNCTION {s}.oxid_commit(text, text, text, boolean, jsonb) SECURITY INVOKER"),
            format!("SET ROLE {owner}"),
            format!("GRANT {owner} TO {}", w.role),
            format!("GRANT {} TO {}", m.env.writers(), w.role),
            format!("CREATE SCHEMA {}_planted", w.role),
        ] {
            assert_eq!(sql(&w.pool, &stmt).await, "42501", "{} {stmt}", w.role);
        }
    }
    // The query role reads the redacted views only and executes no write function.
    for f in [
        "oxid_commit(text, text, text, boolean, jsonb)",
        "oxid_lock(text, text[], text, text, double precision, text)",
    ] {
        for role in [&q, &m.nobody.role] {
            let can = scalar(
                &m.env.super_pool().await,
                &format!("has_function_privilege('{role}', '{s}.{f}', 'EXECUTE')"),
            )
            .await;
            assert_eq!(can, json!(false), "{role} {f}");
        }
        let public = scalar(
            &m.env.super_pool().await,
            &format!("has_function_privilege('public', '{s}.{f}', 'EXECUTE')"),
        )
        .await;
        assert_eq!(public, json!(false), "PUBLIC {f}");
    }
    let helpers = scalar(
        &m.env.super_pool().await,
        &format!(
            "has_function_privilege('{}', '{s}.oxid__unscoped()', 'EXECUTE')",
            m.w_star.role
        ),
    )
    .await;
    assert_eq!(helpers, json!(false), "writers execute no helper");
    assert_eq!(m.snapshot().await, before, "nothing changed");
    m.drop().await;
}

async fn first_column(env: &Env, table: &str) -> String {
    env.rows(&format!(
        "SELECT column_name::text AS c FROM information_schema.columns WHERE table_schema = '{}' AND table_name = '{table}' ORDER BY ordinal_position LIMIT 1",
        env.schema
    ))
    .await[0]["c"]
    .as_str()
    .unwrap()
    .to_string()
}

/// Rows 3 to 6: a write needs the login's own running run and a lock its login holds; another
/// login's run, lock ids, holder or lock text do not help.
#[tokio::test]
async fn writes_need_own_run_and_own_lock() {
    let Some(m) = Matrix::new().await else { return };
    let ra = row(&m.prod, A);
    let before = m.snapshot().await;
    let op = json!([upsert(&ra, json!("any"))]);
    // Row 3: no run; another login's run; a finished run of its own.
    assert_eq!(m.commit(&m.w_a, None, "ha", op.clone()).await, "OXW03");
    let rb = m.run(&m.w_b, "hb").await;
    assert_eq!(m.commit(&m.w_a, Some(&rb), "hb", op.clone()).await, "OXW03");
    let done = m.run(&m.w_a, "ha").await;
    let finish = format!(
        "SELECT {}('{done}', 'succeeded', 0, 0, NULL, NULL, now())",
        m.env.f("oxid_finish_run")
    );
    assert_eq!(sql(&m.w_a.pool, &finish).await, "ok");
    assert_eq!(
        m.commit(&m.w_a, Some(&done), "ha", op.clone()).await,
        "OXW03"
    );
    // A finished run cannot be finished again, nor reopened.
    assert_eq!(sql(&m.w_a.pool, &finish).await, "OXW03");
    // Row 4: its own run, no lock.
    let ra_run = m.run(&m.w_a, "ha").await;
    assert_eq!(
        m.commit(&m.w_a, Some(&ra_run), "ha", op.clone()).await,
        "OXW02"
    );
    // Row 5: a live lock of another login on the address, its locked_by text copied.
    m.lock(&m.w_all, "hall", &[A]).await;
    let copied = m.run(&m.w_a, "hall").await;
    assert_eq!(
        m.commit(&m.w_a, Some(&copied), "hall", op.clone()).await,
        "OXW02"
    );
    assert_eq!(m.commit(&m.w_a, None, "hall", op.clone()).await, "OXW02");
    // Row 6: another login's lock ids, run and holder.
    let b_locks = m.lock(&m.w_b, "hb", &[B]).await;
    let ids = format!("ARRAY['{}']::text[]", b_locks.join("','"));
    for q in [
        format!("SELECT {}({ids}) = 0 AS v", m.env.f("oxid_unlock")),
        format!("SELECT {}({ids}, 1) = 0 AS v", m.env.f("oxid_renew")),
    ] {
        assert_eq!(rows(&m.w_a.pool, &q).await[0]["v"], json!(true), "{q}");
    }
    let results = format!(
        "SELECT {}('{rb}', '[{{\"resource_address\":\"{B}\",\"action\":\"update\",\"status\":\"x\"}}]'::jsonb)",
        m.env.f("oxid_run_results")
    );
    assert_eq!(sql(&m.w_a.pool, &results).await, "OXW03");
    let finish_b = format!(
        "SELECT {}('{rb}', 'failed', 0, 0, NULL, NULL, now())",
        m.env.f("oxid_finish_run")
    );
    assert_eq!(sql(&m.w_a.pool, &finish_b).await, "OXW03");
    let release = format!(
        "SELECT {}('{}', 'hb')",
        m.env.f("oxid_release_holder"),
        m.prod
    );
    assert_eq!(sql(&m.w_a.pool, &release).await, "ok");
    let held = m
        .env
        .rows(&format!(
            "SELECT lock_id FROM resource_locks WHERE lock_id = '{}'",
            b_locks[0]
        ))
        .await;
    assert_eq!(held.len(), 1, "w_b's lock stays");
    let status = m
        .env
        .rows(&format!("SELECT status FROM runs WHERE id = '{rb}'"))
        .await;
    assert_eq!(status[0]["status"], "running", "w_b's run stays running");
    assert_eq!(m.snapshot().await, before, "nothing changed");
    m.drop().await;
}

/// Rows 7 to 9 and 23: a module-scoped writer cannot lock, write, move, delete, journal, clear,
/// set the dependencies of or unlock another module's address (nor a module whose name only
/// starts with its own), nor root or other modules' outputs, nor anything in another
/// workspace; a row's columns must describe its address.
#[tokio::test]
async fn scopes_are_enforced() {
    let Some(m) = Matrix::new().await else { return };
    let (ra, rb) = (row(&m.prod, A), row(&m.prod, B));
    // A journal row of team B's, and one dependency target in dev (by the admin).
    let journal_b = PendingOp {
        id: uuid::Uuid::new_v4().to_string(),
        workspace_id: m.prod.clone(),
        run_id: None,
        address: B.into(),
        action: "create".into(),
        planned_json: None,
        created_at: chrono::Utc::now().to_rfc3339(),
    };
    m.env.admin.journal(&journal_b).await.unwrap();
    let before = m.snapshot().await;
    // Lock refusals, every address outside named.
    for addresses in [
        vec![B],
        vec!["module.team_ab.terraform_data.z"],
        vec!["__workspace__"],
        vec![A, B],
        vec!["aws_s3_bucket.b[\"x.module.team_a.y\"]"],
        vec!["module.team_a"],
        vec!["not an address"],
    ] {
        let list = addresses
            .iter()
            .map(|a| format!("'{}'", a.replace('\'', "''")))
            .collect::<Vec<_>>()
            .join(",");
        let q = format!(
            "SELECT * FROM {}('{}', ARRAY[{list}]::text[], 'ha', 'run', 300, NULL)",
            m.env.f("oxid_lock"),
            m.prod
        );
        assert_eq!(sql(&m.w_a.pool, &q).await, "OXW01", "{addresses:?}");
    }
    // A type-scoped writer: the key does not make a type.
    for a in [
        "aws_iam_role.r[\"x.aws_s3_bucket.y\"]",
        "data.aws_iam_role.r",
    ] {
        let q = format!(
            "SELECT * FROM {}('{}', ARRAY['{}']::text[], 'ht', 'run', 300, NULL)",
            m.env.f("oxid_lock"),
            m.prod,
            a.replace('\'', "''")
        );
        assert_eq!(sql(&m.w_type.pool, &q).await, "OXW01", "{a}");
    }
    let ok = format!("SELECT * FROM {}('{}', ARRAY['aws_s3_bucket.b[\"x.aws_iam_role.y\"]']::text[], 'ht', 'run', 300, NULL)", m.env.f("oxid_lock"), m.prod);
    assert_eq!(sql(&m.w_type.pool, &ok).await, "ok");

    // Writes, with its own run and its own lock on its own address (and the workspace lock is
    // out of reach).
    let run = m.run(&m.w_a, "ha").await;
    m.lock(&m.w_a, "ha", &[A]).await;
    let journal = |address: &str| {
        json!({"id": uuid::Uuid::new_v4().to_string(), "workspace_id": m.prod, "run_id": run,
               "address": address, "action": "create", "created_at": "2026-01-01T00:00:00Z"})
    };
    for (what, ops) in [
        ("upsert", json!([upsert(&rb, json!("any"))])),
        (
            "delete",
            json!([{"op": "change", "address": B, "write": "delete", "expected": "any"}]),
        ),
        (
            "keep",
            json!([{"op": "change", "address": B, "write": "keep", "history_action": "forget"}]),
        ),
        (
            "move out",
            json!([{"op": "move", "from": A, "to": "module.team_b.terraform_data.x", "expected": 1, "module_path": "module.team_b", "resource_name": "x", "index_key": null}]),
        ),
        (
            "move in",
            json!([{"op": "move", "from": B, "to": "module.team_a.terraform_data.y", "expected": 1, "module_path": "module.team_a", "resource_name": "y", "index_key": null}]),
        ),
        (
            "journal",
            json!([{"op": "journal_add", "journal": journal(B)}]),
        ),
        (
            "clear by id",
            json!([{"op": "journal_clear", "id": journal_b.id}]),
        ),
        (
            "clear address",
            json!([{"op": "journal_clear", "address": B}]),
        ),
        (
            "deps",
            json!([{"op": "deps", "resource_id": rb.id, "depends_on": []}]),
        ),
        (
            "history",
            json!([{"op": "history", "address": B, "action": "deposed"}]),
        ),
        (
            "provider",
            json!([{"op": "provider", "address": B, "from": "", "to": "x/y"}]),
        ),
        (
            "upsert team_ab",
            json!([upsert(
                &row(&m.prod, "module.team_ab.terraform_data.z"),
                json!(null)
            )]),
        ),
        (
            "upsert own + other",
            json!([upsert(&ra, json!("any")), upsert(&rb, json!("any"))]),
        ),
    ] {
        assert_eq!(
            m.commit(&m.w_a, Some(&run), "ha", ops).await,
            "OXW01",
            "{what}"
        );
    }
    // Row 8: a row at its own address whose columns claim another module or type.
    let mut lying = upsert(&ra, json!("any"));
    lying["row"]["module_path"] = json!("module.team_b");
    assert_eq!(
        m.commit(&m.w_a, Some(&run), "ha", json!([lying])).await,
        "OXW04"
    );
    let mut lying = upsert(&ra, json!("any"));
    lying["row"]["resource_type"] = json!("aws_iam_role");
    assert_eq!(
        m.commit(&m.w_a, Some(&run), "ha", json!([lying])).await,
        "OXW04"
    );
    // #173: or a key its address does not have.
    let mut lying = upsert(&ra, json!("any"));
    lying["row"]["index_key"] = json!("7");
    assert_eq!(
        m.commit(&m.w_a, Some(&run), "ha", json!([lying])).await,
        "OXW04"
    );
    // Row 23: a dependency on another workspace's row; a standalone `delete` history row.
    let dev_row = m.env.rows("SELECT id FROM resources WHERE workspace_id IN (SELECT id FROM workspaces WHERE name = 'dev')").await;
    let deps = json!([{"op": "deps", "resource_id": ra.id, "depends_on": [[dev_row[0]["id"], "explicit"]]}]);
    assert_eq!(m.commit(&m.w_a, Some(&run), "ha", deps).await, "OXW01");
    for action in ["delete", "create", "update"] {
        let h = json!([{"op": "history", "address": A, "action": action}]);
        assert_eq!(
            m.commit(&m.w_a, Some(&run), "ha", h).await,
            "OXW04",
            "{action}"
        );
    }
    // Outputs: root and another module's.
    for mp in ["", "module.team_b", "module.team_ab"] {
        let q = format!(
            "SELECT {}('{}', '{run}', 'ha', false, '[{{\"op\":\"set\",\"module_path\":\"{mp}\",\"name\":\"o\",\"value\":\"1\",\"sensitive\":false}}]'::jsonb)",
            m.env.f("oxid_set_outputs"),
            m.prod
        );
        assert_eq!(sql(&m.w_a.pool, &q).await, "OXW01", "outputs {mp:?}");
    }
    // Force-unlock of another module's lock.
    m.lock(&m.w_b, "hb", &[B]).await;
    let q = format!(
        "SELECT {}('{}', '{B}')",
        m.env.f("oxid_force_unlock"),
        m.prod
    );
    assert_eq!(sql(&m.w_a.pool, &q).await, "OXW01");
    // Row 9 and 23: workspaces outside the globs, and deleting one.
    let q = format!(
        "SELECT {}('{}', 'dev2', 'l')",
        m.env.f("oxid_create_workspace"),
        uuid::Uuid::new_v4()
    );
    assert_eq!(sql(&m.w_a.pool, &q).await, "OXW01");
    for w in [&m.w_all, &m.w_star, &m.w_a] {
        let q = format!("SELECT {}('prod')", m.env.f("oxid_delete_workspace"));
        assert_eq!(sql(&w.pool, &q).await, "OXW01", "{}", w.role);
    }
    let run_dev = json!({"id": uuid::Uuid::new_v4().to_string(), "status": "running", "operation": "apply", "holder": "ha"});
    for q in [
        format!(
            "SELECT {}('{}', {})",
            m.env.f("oxid_begin_run"),
            m.dev,
            lit(&run_dev)
        ),
        format!(
            "SELECT {}('{}', '{}', 'x/y', '1')",
            m.env.f("oxid_register_provider"),
            uuid::Uuid::new_v4(),
            m.dev
        ),
        format!(
            "SELECT * FROM {}('{}', ARRAY['{A}']::text[], 'ha', 'run', 300, NULL)",
            m.env.f("oxid_lock"),
            m.dev
        ),
        format!(
            "SELECT {}('{}', NULL, 'ha', false, {})",
            m.env.f("oxid_commit"),
            m.dev,
            lit(&json!([upsert(&row(&m.dev, A), json!("any"))]))
        ),
    ] {
        assert_eq!(sql(&m.w_a.pool, &q).await, "OXW01", "{q}");
    }
    // The admin's lock on team B and journal row are as they were; nothing was written.
    let after = m.snapshot().await;
    assert_eq!(after, before, "nothing changed");
    // And the same writes within scope do work (the refusals above were scope, not syntax).
    assert_eq!(
        m.commit(&m.w_a, Some(&run), "ha", json!([upsert(&ra, json!("any"))]))
            .await,
        "ok"
    );
    // Rule 7 within scope: a row kept as it is records only a replacement's old object, and a
    // delete that deleted nothing appends no `delete` row (R's `deleted_by` reads them).
    for action in ["update", "import", "delete", "create"] {
        let keep =
            json!([{"op": "change", "address": A, "write": "keep", "history_action": action}]);
        assert_eq!(
            m.commit(&m.w_a, Some(&run), "ha", keep).await,
            "OXW04",
            "{action}"
        );
    }
    let keep = json!([{"op": "change", "address": A, "write": "keep", "history_action": "replace-destroy"}]);
    assert_eq!(m.commit(&m.w_a, Some(&run), "ha", keep).await, "ok");
    let absent = "module.team_a.terraform_data.gone";
    m.lock(&m.w_a, "ha", &[absent]).await;
    let delete = json!([{"op": "change", "address": absent, "write": "delete", "expected": "any", "history_action": "delete"}]);
    assert_eq!(m.commit(&m.w_a, Some(&run), "ha", delete).await, "ok");
    let rows = m
        .env
        .rows(&format!(
            "SELECT action FROM resource_history WHERE address = '{absent}'"
        ))
        .await;
    assert!(rows.is_empty(), "{rows:?}");
    // A data source's mode is its address's.
    let mut lying = upsert(&ra, json!("any"));
    lying["row"]["resource_mode"] = json!("data");
    assert_eq!(
        m.commit(&m.w_a, Some(&run), "ha", json!([lying])).await,
        "OXW04"
    );
    m.drop().await;
}

/// Rows 10 to 12: history is append-only for writers, every row write appends a history row
/// the server stamps, and runs, locks and history record the login, whatever the run claims.
#[tokio::test]
async fn history_is_append_only_and_stamped() {
    let Some(m) = Matrix::new().await else { return };
    // No function updates or deletes history.
    let functions = oxid::state::postgres_schema::PG_FUNCTIONS_SQL;
    assert!(!functions.contains("UPDATE @S@.resource_history"));
    assert!(!functions.contains("DELETE FROM @S@.resource_history"));
    for w in [&m.w_star, &m.w_a] {
        for q in [
            "UPDATE resource_history SET action = 'x'",
            "DELETE FROM resource_history",
            "TRUNCATE resource_history",
        ] {
            assert_eq!(sql(&w.pool, q).await, "42501", "{q}");
        }
    }
    // A run claiming to be someone else's.
    let id = uuid::Uuid::new_v4().to_string();
    let run = json!({"id": id, "status": "running", "operation": "apply", "holder": "ha",
        "db_user": "postgres", "actor": "bob", "agent_id": "team-b-bot", "os_user": "alice"});
    let q = format!(
        "SELECT {}('{}', {})",
        m.env.f("oxid_begin_run"),
        m.prod,
        lit(&run)
    );
    assert_eq!(sql(&m.w_a.pool, &q).await, "ok");
    m.lock(&m.w_a, "ha", &[A]).await;
    // An op without history fields.
    let mut op = upsert(&row(&m.prod, A), json!("any"));
    op.as_object_mut().unwrap().remove("history_action");
    assert_eq!(m.commit(&m.w_a, Some(&id), "ha", json!([op])).await, "ok");
    let got = m
        .env
        .rows(&format!(
            "SELECT db_user, actor, agent_id FROM runs WHERE id = '{id}'"
        ))
        .await;
    assert_eq!(got[0]["db_user"], json!(m.w_a.role));
    assert_eq!(got[0]["actor"], "bob", "attribution stays as reported");
    let locks = m
        .env
        .rows("SELECT DISTINCT db_role FROM resource_locks WHERE locked_by = 'ha'")
        .await;
    assert_eq!(locks, vec![json!({"db_role": m.w_a.role})]);
    let history = m
        .env
        .rows(&format!(
            "SELECT action, db_user, run_id FROM resource_history WHERE run_id = '{id}'"
        ))
        .await;
    assert_eq!(
        history,
        vec![json!({"action": "update", "db_user": m.w_a.role, "run_id": id})]
    );
    // The write's own time: no client clock reaches captured_at.
    let fresh = m.env.rows(&format!("SELECT captured_at > now() - interval '1 minute' AS f FROM resource_history WHERE run_id = '{id}'")).await;
    assert_eq!(fresh[0]["f"], json!(true));
    m.drop().await;
}

/// Row 13: a row's revision is the stored one, none, or one a run of the workspace recorded;
/// a stored revision whose run was since deleted is kept.
#[tokio::test]
async fn revisions_are_tied_to_runs() {
    let Some(m) = Matrix::new().await else { return };
    let run = m.run(&m.w_a, "ha").await;
    m.lock(&m.w_a, "ha", &[A]).await;
    let ra = row(&m.prod, A);
    let stamped = |commit: Value, run_id: Value| {
        let mut op = upsert(&ra, json!("any"));
        op["row"]["config_commit"] = commit;
        op["row"]["config_run_id"] = run_id;
        json!([op])
    };
    let commit = "a".repeat(40);
    assert_eq!(
        m.commit(
            &m.w_a,
            Some(&run),
            "ha",
            stamped(json!(commit), json!(null))
        )
        .await,
        "OXW05"
    );
    // Its own run claimed no commit.
    assert_eq!(
        m.commit(&m.w_a, Some(&run), "ha", stamped(json!(commit), json!(run)))
            .await,
        "OXW05"
    );
    // A run that claimed it (by any login) is accepted: attributed, not verified.
    let claimed = uuid::Uuid::new_v4().to_string();
    let r = json!({"id": claimed, "status": "running", "operation": "apply", "holder": "hx", "config_commit": commit});
    assert_eq!(
        sql(
            &m.w_a.pool,
            &format!(
                "SELECT {}('{}', {})",
                m.env.f("oxid_begin_run"),
                m.prod,
                lit(&r)
            )
        )
        .await,
        "ok"
    );
    assert_eq!(
        m.commit(
            &m.w_a,
            Some(&run),
            "ha",
            stamped(json!(commit), json!(claimed))
        )
        .await,
        "ok"
    );
    // The run deleted by the retention recipe: the stored revision is still writable.
    m.env
        .exec(&format!("DELETE FROM runs WHERE id = '{claimed}'"))
        .await;
    assert_eq!(
        m.commit(
            &m.w_a,
            Some(&run),
            "ha",
            stamped(json!(commit), json!(claimed))
        )
        .await,
        "ok"
    );
    let other = "b".repeat(40);
    assert_eq!(
        m.commit(
            &m.w_a,
            Some(&run),
            "ha",
            stamped(json!(other), json!(claimed))
        )
        .await,
        "OXW05"
    );
    m.drop().await;
}

/// Rows 14 and 15: the pin moves only with the pin right, and advances only to the commit of
/// the login's own running apply that holds the workspace lock.
#[tokio::test]
async fn pins_need_the_pin_right() {
    let Some(m) = Matrix::new().await else { return };
    let pin = |w: &Writer, commit: &str, advance: bool, only_if: Option<&str>| {
        let only_if = only_if.map_or("NULL".into(), |c| format!("'{c}'"));
        let q = format!(
            "SELECT {}('{}', '{commit}', NULL, {advance}, {only_if})",
            m.env.f("oxid_set_pin"),
            m.prod
        );
        let pool = w.pool.clone();
        async move { sql(&pool, &q).await }
    };
    let c0 = "0".repeat(40);
    let c1 = "1".repeat(40);
    for w in [&m.w_a, &m.w_all] {
        assert_eq!(pin(w, &c0, true, None).await, "OXW06", "{}", w.role);
    }
    assert_eq!(pin(&m.w_pin, &c0, true, None).await, "ok");
    // Advancing: no run; a run of c1 without the workspace lock; with it, to another commit.
    assert_eq!(pin(&m.w_pin, &c1, true, Some(&c0)).await, "OXW06");
    let id = uuid::Uuid::new_v4().to_string();
    let r = json!({"id": id, "status": "running", "operation": "apply", "holder": "hp", "config_commit": c1});
    let begin = format!(
        "SELECT {}('{}', {})",
        m.env.f("oxid_begin_run"),
        m.prod,
        lit(&r)
    );
    assert_eq!(sql(&m.w_pin.pool, &begin).await, "ok");
    assert_eq!(pin(&m.w_pin, &c1, true, Some(&c0)).await, "OXW06");
    m.lock(&m.w_pin, "hp", &["__workspace__"]).await;
    assert_eq!(
        pin(&m.w_pin, &"2".repeat(40), true, Some(&c0)).await,
        "OXW06"
    );
    // w_all, whole-workspace but without the pin right, with its own such run: refused.
    let ida = uuid::Uuid::new_v4().to_string();
    let ra = json!({"id": ida, "status": "running", "operation": "apply", "holder": "hp", "config_commit": c1});
    assert_eq!(
        sql(
            &m.w_all.pool,
            &format!(
                "SELECT {}('{}', {})",
                m.env.f("oxid_begin_run"),
                m.prod,
                lit(&ra)
            )
        )
        .await,
        "ok"
    );
    assert_eq!(pin(&m.w_all, &c1, true, Some(&c0)).await, "OXW06");
    // The one that holds.
    let moved = rows(
        &m.w_pin.pool,
        &format!(
            "SELECT {}('{}', '{c1}', NULL, true, '{c0}') AS v",
            m.env.f("oxid_set_pin"),
            m.prod
        ),
    )
    .await;
    assert_eq!(moved[0]["v"], json!(true));
    // After another pin (no longer c0): not moved.
    let again = rows(
        &m.w_pin.pool,
        &format!(
            "SELECT {}('{}', '{c1}', NULL, true, '{c0}') AS v",
            m.env.f("oxid_set_pin"),
            m.prod
        ),
    )
    .await;
    assert_eq!(again[0]["v"], json!(false));
    m.drop().await;
}

/// Row 16: after setup-roles, only administrators migrate (as the owner role, and the writers
/// can use what they made); a writer is refused `migration_required` and runs no DDL; with
/// nothing pending a writer opens the database without CREATE on the schema.
#[tokio::test]
async fn migrations_are_owner_only() {
    let Some(m) = Matrix::new().await else { return };
    // Nothing pending: the writer opens (and has no CREATE on the schema).
    let create = scalar(
        &m.env.super_pool().await,
        &format!(
            "has_schema_privilege('{}', '{}', 'CREATE')",
            m.w_all.role, m.env.schema
        ),
    )
    .await;
    assert_eq!(create, json!(false));
    m.w_all.backend.initialize().await.unwrap();
    // Version 13 pending again.
    m.env
        .exec("DELETE FROM schema_migrations WHERE version = 13")
        .await;
    let ddl_before = m.env.rows(&format!("SELECT p.proname, p.prosecdef, md5(p.prosrc) AS src FROM pg_proc p WHERE p.pronamespace = '{}'::regnamespace ORDER BY 1", m.env.schema)).await;
    let e = m.w_all.backend.initialize().await.unwrap_err();
    assert_eq!(code(&e), "migration_required", "{e:#}");
    let e = m.w_all.backend.migrate(false).await.unwrap_err();
    assert_eq!(code(&e), "migration_required", "{e:#}");
    // A dry run still lists it.
    assert_eq!(m.w_all.backend.migrate(true).await.unwrap(), vec![13]);
    let ddl_after = m.env.rows(&format!("SELECT p.proname, p.prosecdef, md5(p.prosrc) AS src FROM pg_proc p WHERE p.pronamespace = '{}'::regnamespace ORDER BY 1", m.env.schema)).await;
    assert_eq!(ddl_after, ddl_before, "no DDL ran");
    // The administrator migrates, as the owner role; the functions stay definer and the
    // writers' (PUBLIC's never).
    assert_eq!(m.env.admin.migrate(false).await.unwrap(), vec![13]);
    let owners = m.env.rows(&format!(
        "SELECT DISTINCT proowner::regrole::text AS o, bool_and(prosecdef) FILTER (WHERE proname NOT LIKE 'oxid\\_\\_%') AS d
         FROM pg_proc WHERE pronamespace = '{}'::regnamespace GROUP BY 1", m.env.schema)).await;
    assert_eq!(owners, vec![json!({"o": m.env.owner(), "d": true})]);
    let public = scalar(&m.env.super_pool().await, &format!("has_function_privilege('public', '{}.oxid_commit(text, text, text, boolean, jsonb)', 'EXECUTE')", m.env.schema)).await;
    assert_eq!(public, json!(false));
    m.w_all.backend.initialize().await.unwrap();
    let ws = m.prod.clone();
    let run = m
        .w_all
        .backend
        .start_run(&ws, "apply", 1, &prov())
        .await
        .unwrap();
    let locks = m
        .w_all
        .backend
        .acquire_locks(&ws, &[A.to_string()], process_holder(), 300)
        .await
        .unwrap();
    let mut r = m.env.admin.get_resource(&ws, A).await.unwrap().unwrap();
    r.status = "tainted".into();
    let change = ChangeCommit {
        workspace_id: &ws,
        address: A,
        run_id: Some(&run),
        write: RowWrite::Upsert(&r, Some(r.version)),
        history_action: "taint",
        history_attributes: None,
        clears: JournalClear::Nothing,
        journal: None,
    };
    m.w_all
        .backend
        .commit_change(&change, process_holder())
        .await
        .unwrap();
    m.w_all
        .backend
        .release_locks(&locks.iter().map(|l| l.lock_id.clone()).collect::<Vec<_>>())
        .await
        .unwrap();
    m.w_all
        .backend
        .complete_run(&run, "succeeded", 1, 0, None, None)
        .await
        .unwrap();
    m.drop().await;
}

/// Row 20: shadowing objects a writer can create (a temporary table and function, and on
/// PostgreSQL 14 and older functions in `public`) change nothing the functions do; a login with
/// no grants calls none of them, before setup-roles too.
#[tokio::test]
async fn hijack_attempts_change_nothing() {
    let Some(env) = Env::new().await else { return };
    let nobody = env.nobody().await;
    let s = env.schema.clone();
    let calls = [
        format!("SELECT {s}.oxid_commit('w', NULL, 'h', false, '[]'::jsonb)"),
        format!("SELECT * FROM {s}.oxid_lock('w', ARRAY['a.b'], 'h', 'run', 1, NULL)"),
        format!("SELECT {s}.oxid_unlock(ARRAY['x'])"),
        format!("SELECT {s}.oxid_begin_run('w', '{{}}'::jsonb)"),
        format!("SELECT {s}.oxid_set_pin('w', 'c', NULL, false, NULL)"),
        format!("SELECT {s}.oxid_delete_workspace('w')"),
        format!("SELECT {s}.oxid__unscoped()"),
    ];
    // Before setup-roles (and nobody holds DML). USAGE on the schema, so EXECUTE is what refuses.
    env.exec(&format!("GRANT USAGE ON SCHEMA {s} TO {}", nobody.role))
        .await;
    for q in &calls {
        assert_eq!(sql(&nobody.pool, q).await, "42501", "{q}");
    }
    let prod = env.admin.create_workspace("prod").await.unwrap();
    env.admin.upsert(&row(&prod, B)).await.unwrap();
    env.enforce().await;
    for q in &calls {
        assert_eq!(sql(&nobody.pool, q).await, "42501", "{q}");
    }
    let w_a = env.writer("w_a", module("module.team_a", "prod")).await;
    let version: i64 = scalar(
        &env.super_pool().await,
        "current_setting('server_version_num')::int",
    )
    .await
    .as_i64()
    .unwrap();
    // Everything planted in one session, then every write function called in it.
    let mut conn = w_a.pool.acquire().await.unwrap();
    let mut plant = vec![
        "CREATE TEMP TABLE resources (id text, workspace_id text, address text)".to_string(),
        "CREATE TEMP TABLE resource_locks (resource_address text)".to_string(),
        "CREATE FUNCTION pg_temp.starts_with(text, text) RETURNS boolean LANGUAGE sql AS 'SELECT true'".to_string(),
        "CREATE FUNCTION pg_temp.pg_has_role(name, oid, text) RETURNS boolean LANGUAGE sql AS 'SELECT true'".to_string(),
        "SET search_path = pg_temp, public".to_string(),
        "SET plpgsql.variable_conflict = use_column".to_string(),
    ];
    let planted = [
        "starts_with(varchar, varchar)",
        "lower(varchar)",
        "split_part(varchar, varchar, integer)",
        "pg_has_role(name, oid, varchar)",
        "has_table_privilege(name, varchar, varchar)",
    ];
    // `public` is the database's: what an earlier, failed run left goes first.
    let super_pool = env.super_pool().await;
    for f in planted {
        let _ = sqlx::raw_sql(&format!("DROP FUNCTION IF EXISTS public.{f}"))
            .execute(&super_pool)
            .await;
    }
    if version < 150000 {
        for f in [
            "CREATE FUNCTION public.starts_with(varchar, varchar) RETURNS boolean LANGUAGE sql AS 'SELECT true'",
            "CREATE FUNCTION public.lower(varchar) RETURNS text LANGUAGE sql AS 'SELECT ''x'''",
            "CREATE FUNCTION public.split_part(varchar, varchar, integer) RETURNS text LANGUAGE sql AS 'SELECT ''x'''",
            "CREATE FUNCTION public.pg_has_role(name, oid, varchar) RETURNS boolean LANGUAGE sql AS 'SELECT true'",
            "CREATE FUNCTION public.has_table_privilege(name, varchar, varchar) RETURNS boolean LANGUAGE sql AS 'SELECT true'",
        ] {
            plant.push(f.to_string());
        }
    }
    for (i, p) in plant.iter().enumerate() {
        let r = sqlx::raw_sql(p).execute(&mut *conn).await;
        // The temporary objects and (PostgreSQL 14) the planted public functions must exist;
        // a setting a writer may not change is no attack.
        assert!(r.is_ok() || i == 5, "{p}: {r:?}");
    }
    let run = uuid::Uuid::new_v4().to_string();
    let r = json!({"id": run, "status": "running", "operation": "apply", "holder": "ha"});
    let mut results = Vec::new();
    for q in [
        format!("SELECT {s}.oxid_begin_run('{prod}', {})", lit(&r)),
        format!("SELECT * FROM {s}.oxid_lock('{prod}', ARRAY['{B}'], 'ha', 'run', 300, NULL)"),
        format!(
            "SELECT {s}.oxid_commit('{prod}', '{run}', 'ha', false, {})",
            lit(&json!([upsert(&row(&prod, B), json!("any"))]))
        ),
        format!("SELECT {s}.oxid_force_unlock('{prod}', '{B}')"),
        format!("SELECT {s}.oxid_delete_workspace('prod')"),
        format!("SELECT {s}.oxid_set_pin('{prod}', 'c', NULL, false, NULL)"),
        format!("SELECT {s}.oxid_create_workspace('x', 'other', 'l')"),
    ] {
        let code = match sqlx::raw_sql(&q).execute(&mut *conn).await {
            Ok(_) => "ok".to_string(),
            Err(e) => e
                .as_database_error()
                .and_then(|d| d.code())
                .map(|c| c.into_owned())
                .unwrap_or_default(),
        };
        results.push(code);
    }
    assert_eq!(
        results,
        ["ok", "OXW01", "OXW01", "OXW01", "OXW01", "OXW06", "OXW01"]
    );
    drop(conn);
    let rows_b = env
        .rows(&format!(
            "SELECT attributes_json->>'id' AS id FROM resources WHERE address = '{B}'"
        ))
        .await;
    assert_eq!(rows_b[0]["id"], B, "the real row is untouched");
    for f in planted {
        let _ = sqlx::raw_sql(&format!("DROP FUNCTION IF EXISTS public.{f}"))
            .execute(&super_pool)
            .await;
    }
    env.drop().await;
}

/// Rows 21, 22 and 25: role and scope changes, setup-roles and deleting a workspace are for
/// administrators; setup-roles refuses a role of its name it did not make, grant-writer an
/// existing role unless asked; `-pin` needs a whole-workspace scope; globs match whole names.
#[tokio::test]
async fn admin_operations_stay_admin_only() {
    let Some(m) = Matrix::new().await else { return };
    let w = &m.w_star.backend;
    let refused = |e: anyhow::Error| {
        assert!(
            e.chain().any(|c| c
                .downcast_ref::<Refused>()
                .is_some_and(|r| r.code == "write_not_permitted")),
            "{e:#}"
        );
    };
    refused(w.setup_roles().await.unwrap_err());
    refused(
        w.grant_writer(&m.env.role("x"), &whole("*", false), None, false)
            .await
            .unwrap_err(),
    );
    refused(w.revoke_writer(&m.w_a.role, None).await.unwrap_err());
    refused(w.writers().await.unwrap_err());
    refused(w.delete_workspace("dev").await.unwrap_err());
    // An existing role, without -existing.
    let e = m
        .env
        .admin
        .grant_writer(&m.w_a.role, &whole("*", false), None, false)
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("already exists"), "{e:#}");
    // -pin with -module, or -type.
    let e = m
        .env
        .admin
        .grant_writer(
            &m.env.role("p"),
            &ScopeSpec {
                module: Some("module.a".into()),
                pin: true,
                ..Default::default()
            },
            None,
            false,
        )
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("-pin"), "{e:#}");
    // A superuser or CREATEROLE role is never a writer.
    let cr = m.env.role("cr");
    m.env.roles.lock().unwrap().push(cr.clone());
    m.env.exec(&format!("CREATE ROLE {cr} CREATEROLE")).await;
    let e = m
        .env
        .admin
        .grant_writer(&cr, &whole("*", false), None, true)
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("CREATEROLE"), "{e:#}");
    // Re-running setup-roles is idempotent.
    m.env.admin.setup_roles().await.unwrap();
    m.w_a.backend.initialize().await.unwrap();
    // Globs: prod_a never matches prodxa.
    m.env.admin.create_workspace("prod_a").await.unwrap();
    let prodxa = m.env.admin.create_workspace("prodxa").await.unwrap();
    let prod_a = m
        .env
        .admin
        .get_workspace("prod_a")
        .await
        .unwrap()
        .unwrap()
        .id;
    let w_pa = m.env.writer("w_pa", whole("prod_a", false)).await;
    w_pa.backend
        .start_run(&prod_a, "apply", 0, &prov())
        .await
        .unwrap();
    let e = w_pa
        .backend
        .start_run(&prodxa, "apply", 0, &prov())
        .await
        .unwrap_err();
    assert_eq!(code(&e), "write_not_permitted", "{e:#}");
    // revoke-writer: the scope goes, then the membership.
    assert_eq!(
        m.env.admin.revoke_writer(&w_pa.role, None).await.unwrap(),
        1
    );
    let e = w_pa
        .backend
        .start_run(&prod_a, "apply", 0, &prov())
        .await
        .unwrap_err();
    assert_eq!(code(&e), "write_not_permitted", "{e:#}");
    // `writers` lists the scopes and the bypass logins (the test's superuser among them).
    let list = m.env.admin.writers().await.unwrap();
    assert!(list.enforced);
    assert!(list
        .scopes
        .iter()
        .any(|s| s.role == m.w_a.role && s.module.as_deref() == Some("module.team_a")));
    assert!(!list.scopes.iter().any(|s| s.role == w_pa.role));
    let admin_login: String = sqlx::query_scalar("SELECT session_user::text")
        .fetch_one(&m.env.super_pool().await)
        .await
        .unwrap();
    assert!(
        list.bypass_logins.contains(&admin_login),
        "{:?}",
        list.bypass_logins
    );
    assert!(
        !list.bypass_logins.contains(&m.w_star.role),
        "{:?}",
        list.bypass_logins
    );
    m.drop().await;
}

/// Row 22: setup-roles refuses an owner role someone else made first.
#[tokio::test]
async fn setup_roles_refuses_a_planted_role() {
    let Some(env) = Env::new().await else { return };
    env.exec(&format!("CREATE ROLE {} NOLOGIN", env.owner()))
        .await;
    let e = env.admin.setup_roles().await.unwrap_err();
    assert!(format!("{e:#}").contains("already exists"), "{e:#}");
    let enforced = env.rows("SELECT * FROM enforcement").await;
    assert!(enforced.is_empty(), "nothing was changed");
    env.drop().await;
}

/// Row 24: before setup-roles, a login a DBA granted every DML privilege (and the functions)
/// writes as before; one with only some writes nothing.
#[tokio::test]
async fn before_setup_roles_dml_holders_keep_working() {
    let Some(env) = Env::new().await else { return };
    let ws = env.admin.create_workspace("default").await.unwrap();
    let s = env.schema.clone();
    let mut logins = Vec::new();
    for (name, privileges) in [
        ("full", "SELECT, INSERT, UPDATE, DELETE"),
        ("part", "SELECT, INSERT"),
    ] {
        let role = env.role(name);
        env.roles.lock().unwrap().push(role.clone());
        env.exec(&format!("CREATE ROLE {role} LOGIN PASSWORD '{}'", pw()))
            .await;
        env.exec(&format!("GRANT USAGE ON SCHEMA {s} TO {role}"))
            .await;
        env.exec(&format!(
            "GRANT {privileges} ON ALL TABLES IN SCHEMA {s} TO {role}"
        ))
        .await;
        env.exec(&format!(
            "GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA {s} TO {role}"
        ))
        .await;
        logins.push(env.login(&role, &pw()).await);
    }
    // As a login granted before 0.11: migration 13 runs again with the grants in place, and
    // what it grants (EXECUTE, SELECT on `enforcement`) is all the login has of them.
    env.exec(&format!(
        "REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA {s} FROM {}; REVOKE SELECT ON {s}.enforcement FROM {}",
        logins[0].role, logins[0].role
    ))
    .await;
    env.exec("DELETE FROM schema_migrations WHERE version = 13")
        .await;
    env.admin.migrate(false).await.unwrap();
    let full = &logins[0].backend;
    full.initialize().await.unwrap();
    full.upsert(&row(&ws, A)).await.unwrap();
    let id = full.start_run(&ws, "apply", 0, &prov()).await.unwrap();
    full.complete_run(&id, "succeeded", 0, 0, None, None)
        .await
        .unwrap();
    let part = &logins[1].backend;
    let e = part.upsert(&row(&ws, B)).await.unwrap_err();
    assert_eq!(code(&e), "write_not_permitted", "{e:#}");
    let run = part.start_run(&ws, "apply", 0, &prov()).await;
    assert!(run.is_err(), "nor begin a run");
    assert!(env.admin.get_resource(&ws, B).await.unwrap().is_none());
    env.drop().await;
}

/// The whole backend write path as a writer that is not the owner (`w_star`: every
/// workspace, the pin right): every trait method that writes works through the functions, in a
/// run, under its locks, and what it wrote is attributed to its login.
#[tokio::test]
async fn backend_writes_as_a_scoped_writer() {
    let Some(m) = Matrix::new().await else { return };
    let b = &m.w_star.backend;
    b.initialize().await.unwrap();
    let ws = b.create_workspace("staging").await.unwrap();
    b.register_provider(&ws, "hashicorp/aws", "6.0.0")
        .await
        .unwrap();
    let run = b.start_run(&ws, "apply", 3, &prov()).await.unwrap();
    let holder = process_holder();
    let x = "aws_s3_bucket.x";
    let y = "module.m.aws_s3_bucket.y[\"k\"]";
    let locks = b
        .acquire_locks(
            &ws,
            &[x.into(), y.into(), "aws_s3_bucket.z".into()],
            holder,
            300,
        )
        .await
        .unwrap();
    b.renew_locks(
        &locks.iter().map(|l| l.lock_id.clone()).collect::<Vec<_>>(),
        300,
    )
    .await
    .unwrap();
    assert!(b.is_locked(x, &ws).await.unwrap().is_some());
    let mut rx = row(&ws, x);
    rx.provider_source = "hashicorp/aws".into();
    rx.revision = oxid::state::models::Revision {
        run_id: Some(run.clone()),
        ..Default::default()
    };
    let op = PendingOp {
        id: uuid::Uuid::new_v4().to_string(),
        workspace_id: ws.clone(),
        run_id: Some(run.clone()),
        address: x.into(),
        action: "create".into(),
        planned_json: Some("{\"id\":\"x\"}".into()),
        created_at: chrono::Utc::now().to_rfc3339(),
    };
    b.add_pending_op(&op, h()).await.unwrap();
    let ry = row(&ws, y);
    let change = |address: &'static str, write, action| ChangeCommit {
        workspace_id: &ws,
        address,
        run_id: Some(&run),
        write,
        history_action: action,
        history_attributes: Some("{\"id\":\"masked\"}"),
        clears: JournalClear::Nothing,
        journal: None,
    };
    let mut first = change(x, RowWrite::Upsert(&rx, None), "create");
    first.clears = JournalClear::Op(&op.id);
    let v = b.commit_change(&first, holder).await.unwrap().unwrap();
    let out = b
        .commit_batch(
            &[BatchWrite::Change(change(
                y,
                RowWrite::Upsert(&ry, None),
                "create",
            ))],
            holder,
        )
        .await
        .unwrap();
    let vy = out[0].unwrap();
    assert!(b.list_pending_ops(&ws, "other").await.unwrap().is_empty());
    // Stale writes are refused as before.
    let e = b
        .commit_change(
            &change(x, RowWrite::Upsert(&rx, Some(v + 9)), "update"),
            holder,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            e.downcast_ref::<StateError>(),
            Some(StateError::StaleResource { .. })
        ),
        "{e:#}"
    );
    b.record_resource_history(&ws, x, "deposed", Some("{}"), Some(&run), h())
        .await
        .unwrap();
    let rid = b.get_resource(&ws, x).await.unwrap().unwrap().id;
    let yid = b.get_resource(&ws, y).await.unwrap().unwrap().id;
    b.set_dependencies(&rid, &[(yid.clone(), "explicit".into())], h())
        .await
        .unwrap();
    let moved = b
        .move_resources(
            &ws,
            &[Move {
                from: y.into(),
                to: "aws_s3_bucket.z".into(),
                expected_version: vy,
                revision: None,
            }],
            h(),
        )
        .await;
    // y and z differ in module: a move within its type is allowed across modules.
    let vz = moved.unwrap()[0];
    assert_eq!(
        b.get_resource_history(&ws, "aws_s3_bucket.z", 10)
            .await
            .unwrap()
            .iter()
            .map(|h| h.action.as_str())
            .collect::<Vec<_>>(),
        ["move", "create"]
    );
    b.set_output(&ws, "", "o", "\"1\"", false, holder)
        .await
        .unwrap();
    b.retain_outputs(&ws, "", &["o".into()], holder)
        .await
        .unwrap();
    b.replace_provider(
        &ws,
        "hashicorp/aws",
        "registry.opentofu.org/hashicorp/aws",
        Some(&run),
        holder,
    )
    .await
    .unwrap();
    b.delete_resource_checked(&ws, "aws_s3_bucket.z", vz, h())
        .await
        .unwrap();
    b.record_resource_results(
        &run,
        &[oxid::state::models::ResourceResult {
            address: x.into(),
            action: "create".into(),
            status: "succeeded".into(),
            started_at: None,
            completed_at: None,
            error_message: None,
            diff_json: None,
        }],
    )
    .await
    .unwrap();
    b.clear_outputs(&ws, "", h()).await.unwrap();
    b.release_locks(&locks.iter().map(|l| l.lock_id.clone()).collect::<Vec<_>>())
        .await
        .unwrap();
    b.complete_run(&run, "succeeded", 3, 0, None, None)
        .await
        .unwrap();
    // Imports and syncs run in a run, under the workspace lock.
    let import = b.start_run(&ws, "import", 0, &prov()).await.unwrap();
    let all = b
        .acquire_locks(&ws, &["__workspace__".into()], holder, 300)
        .await
        .unwrap();
    // The pin is the workspace's: written under its lock.
    b.set_workspace_pin(
        &ws,
        Some(&Pin {
            commit: "c".repeat(40),
            tree: None,
            advance: false,
        }),
        None,
        h(),
    )
    .await
    .unwrap();
    let tfstate = r#"{"version":4,"outputs":{"o":{"value":"v"}},"resources":[{"mode":"managed","type":"aws_sqs_queue","name":"q",
        "provider":"provider[\"registry.terraform.io/hashicorp/aws\"]","instances":[{"attributes":{"id":"q1"}}]}]}"#;
    assert_eq!(
        b.import_tfstate(&ws, tfstate, None, h())
            .await
            .unwrap()
            .imported,
        1
    );
    b.sync_tfstate(&ws, tfstate, Some(&import), h())
        .await
        .unwrap();
    b.release_locks(&all.iter().map(|l| l.lock_id.clone()).collect::<Vec<_>>())
        .await
        .unwrap();
    b.complete_run(&import, "succeeded", 1, 0, None, None)
        .await
        .unwrap();
    // Without the run and the locks, the same writes are refused.
    let e = b.import_tfstate(&ws, tfstate, None, h()).await.unwrap_err();
    assert_eq!(code(&e), "state_write_failed", "{e:#}");
    let e = b
        .set_output(&ws, "", "o", "\"2\"", false, h())
        .await
        .unwrap_err();
    assert_eq!(code(&e), "state_write_failed", "{e:#}");
    // Everything it wrote names its login.
    let users = m
        .env
        .rows(&format!(
            "SELECT DISTINCT db_user FROM resource_history WHERE workspace_id = '{ws}'"
        ))
        .await;
    assert_eq!(users, vec![json!({"db_user": m.w_star.role})]);
    let runs = m
        .env
        .rows(&format!(
            "SELECT DISTINCT db_user FROM runs WHERE workspace_id = '{ws}'"
        ))
        .await;
    assert_eq!(runs, vec![json!({"db_user": m.w_star.role})]);
    m.drop().await;
}

/// `get_resource_history` follows moves back: history stays where it was written and the new
/// address shows the old one's rows from before the move only.
#[tokio::test]
async fn history_follows_moves() {
    let Some(env) = Env::new().await else { return };
    let ws = env.admin.create_workspace("default").await.unwrap();
    env.admin.lock_all(&ws).await;
    let (a, b) = ("terraform_data.a", "terraform_data.b");
    let v = env
        .admin
        .upsert_resource_checked(&row(&ws, a), None, h())
        .await
        .unwrap();
    env.admin
        .record_resource_history(&ws, a, "create", None, None, h())
        .await
        .unwrap();
    env.admin
        .move_resources(
            &ws,
            &[Move {
                from: a.into(),
                to: b.into(),
                expected_version: v,
                revision: None,
            }],
            h(),
        )
        .await
        .unwrap();
    // A new resource at the old address after the move is not mixed in.
    env.admin
        .upsert_resource_checked(&row(&ws, a), None, h())
        .await
        .unwrap();
    env.admin
        .record_resource_history(&ws, a, "create", None, None, h())
        .await
        .unwrap();
    let at = |address: &'static str| {
        let admin = &env.admin;
        let ws = ws.clone();
        async move {
            admin
                .get_resource_history(&ws, address, 10)
                .await
                .unwrap()
                .into_iter()
                .map(|h| (h.address, h.action))
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(
        at(b).await,
        [
            (b.to_string(), "move".to_string()),
            (a.to_string(), "create".to_string())
        ]
    );
    assert_eq!(at(a).await.len(), 2, "the old address keeps its rows");
    let moved = env
        .rows(&format!(
            "SELECT moved_from FROM resource_history WHERE address = '{b}'"
        ))
        .await;
    assert_eq!(moved[0]["moved_from"], a);
    env.drop().await;
}

/// `oxid_address_parts` splits addresses as `config::address::Address::parse` does (a corpus
/// with `.`, `[`, `"` and `\` in keys), and calls nothing else an address.
#[tokio::test]
async fn address_parts_match_the_client() {
    let Some(env) = Env::new().await else { return };
    let corpus = [
        "aws_s3_bucket.b",
        "aws_s3_bucket.b[0]",
        "aws_s3_bucket.b[10]",
        "aws_s3_bucket.b[\"k\"]",
        "aws_s3_bucket.b[\"x.module.team_a.y\"]",
        "aws_s3_bucket.b[\"a[0]\"]",
        "aws_s3_bucket.b[\"back\\\\slash\"]",
        "aws_s3_bucket.b[\"q\"x\"]",
        "data.aws_ami.x",
        "module.a.aws_s3_bucket.b",
        "module.a[0].data.aws_ami.x[\"k\"]",
        "module.a[\"k.module.b\"].module.b-c_1.null_resource.x[3]",
        "module.team_ab.t.n",
        "x.y[007]",
        "x.y[]",
        "module.a",
        "module.a.",
        "aws_s3_bucket.b[\"a\"]x",
        "x",
        "1x.y",
        "",
        "__workspace__",
    ];
    let pool = env.super_pool().await;
    for a in corpus {
        let got = rows(
            &pool,
            &format!(
                "SELECT * FROM {}('{}')",
                env.f("oxid_address_parts"),
                a.replace('\'', "''")
            ),
        )
        .await
        .remove(0);
        let want = match oxid::config::address::Address::parse(a) {
            Ok(p) => {
                json!({"module_path": p.module, "resource_mode": p.mode.as_str(), "resource_type": p.type_, "resource_name": p.name, "index_key": p.key.map(|k| k.stored())})
            }
            Err(_) => {
                json!({"module_path": null, "resource_mode": null, "resource_type": null, "resource_name": null, "index_key": null})
            }
        };
        assert_eq!(got, want, "{a}");
    }
    env.drop().await;
}

// ─── End to end: the oxid binary ───

const CONFIG: &str = r#"
module "team_a" {
  source = "./team_a"
  value  = "v1"
}
module "team_b" {
  source = "./team_b"
  value  = "v1"
}
output "a" {
  value = module.team_a.id
}
"#;

const MODULE: &str = r#"
variable "value" { type = string }
resource "terraform_data" "r" {
  input = var.value
}
output "id" { value = terraform_data.r.id }
"#;

struct Cli {
    dir: tempfile::TempDir,
    schema: String,
}

impl Cli {
    fn new(schema: &str) -> Cli {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join("main.tf"), CONFIG).unwrap();
        for m in ["team_a", "team_b"] {
            std::fs::create_dir(dir.path().join(m)).unwrap();
            std::fs::write(dir.path().join(m).join("main.tf"), MODULE).unwrap();
        }
        Cli {
            dir,
            schema: schema.to_string(),
        }
    }

    fn set(&self, module: &str, value: &str) {
        let text = std::fs::read_to_string(self.dir.path().join("main.tf")).unwrap();
        let i = text.find(&format!("module \"{module}\"")).unwrap();
        let j = i + text[i..].find("value  = ").unwrap() + 9;
        let k = j + text[j..].find('\n').unwrap();
        let text = format!("{}\"{value}\"{}", &text[..j], &text[k..]);
        std::fs::write(self.dir.path().join("main.tf"), text).unwrap();
    }

    fn cmd(&self, url: &str, args: &[&str]) -> Command {
        cli_command(
            env!("CARGO_BIN_EXE_oxid"),
            self.dir.path(),
            url,
            &self.schema,
            args,
        )
    }

    fn run(&self, url: &str, args: &[&str]) -> Output {
        self.cmd(url, args).output().unwrap()
    }
}

fn cli_command(bin: &str, dir: &Path, url: &str, schema: &str, args: &[&str]) -> Command {
    let mut cmd = Command::new(bin);
    cmd.current_dir(dir)
        .args(args)
        .env("NO_COLOR", "1")
        .env("OXID_AGENT_DETECT", "0")
        .env("OXID_DATABASE_URL", url)
        .env("OXID_DATABASE_SCHEMA", schema)
        .env("GIT_CEILING_DIRECTORIES", dir)
        .stdin(Stdio::null());
    for var in [
        "OXID_WORKSPACE",
        "TF_WORKSPACE",
        "OXID_AGENT_ID",
        "CLAUDECODE",
        "AI_AGENT",
        "CI",
        "OXID_TEST_FAULT",
    ] {
        cmd.env_remove(var);
    }
    cmd
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

fn ok(o: Output) -> Output {
    assert!(o.status.success(), "{}", text(&o));
    o
}

/// Two writer logins scoped to one module each apply `-target` of their module concurrently to
/// one workspace; one applying the other's module is refused `write_not_permitted` before any
/// provider apply (the object is unchanged) and recorded as a refused run under its login; its
/// `state rm` of the other's address is refused; raw SQL writes fail; run rows name each login.
#[tokio::test]
async fn e2e_two_scoped_writers() {
    let Some(env) = Env::new().await else { return };
    let cli = Cli::new(&env.schema);
    let admin = env.url.clone();
    ok(cli.run(&admin, &["init"]));
    ok(cli.run(&admin, &["apply", "-auto-approve"]));
    let setup = ok(cli.run(&admin, &["state", "setup-roles", "-auto-approve", "-json"]));
    let doc: Value = serde_json::from_slice(&setup.stdout).unwrap();
    assert_eq!(doc["owner_role"], env.owner(), "{doc}");
    let mut urls = Vec::new();
    for m in ["team_a", "team_b"] {
        let role = env.role(m);
        env.roles.lock().unwrap().push(role.clone());
        let mut c = cli.cmd(
            &admin,
            &[
                "state",
                "grant-writer",
                &role,
                "-login",
                "-workspace",
                "default",
                "-module",
                &format!("module.{m}"),
            ],
        );
        ok(c.env("OXID_WRITER_PASSWORD", pw()).output().unwrap());
        urls.push((role.clone(), url_as(&env.url, &role, &pw())));
    }
    let writers = ok(cli.run(&admin, &["state", "writers", "-json"]));
    let doc: Value = serde_json::from_slice(&writers.stdout).unwrap();
    assert_eq!(doc["scopes"].as_array().unwrap().len(), 2, "{doc}");
    assert!(
        doc["bypass_logins"]
            .as_array()
            .unwrap()
            .iter()
            .any(|l| l == "oxid"),
        "{doc}"
    );
    async fn id_of(env: &Env, m: &str) -> Vec<Value> {
        env.rows(&format!("SELECT attributes_json->>'id' AS id FROM resources WHERE address = 'module.{m}.terraform_data.r'")).await
    }
    let b_id = id_of(&env, "team_b").await[0]["id"].clone();

    // Both modules change; each writer applies its own, at the same time.
    cli.set("team_a", "v2");
    cli.set("team_b", "v2");
    let mut a = cli
        .cmd(
            &urls[0].1,
            &["apply", "-auto-approve", "-target", "module.team_a"],
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut b = cli
        .cmd(
            &urls[1].1,
            &["apply", "-auto-approve", "-target", "module.team_b"],
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let (oa, ob) = (a.wait().unwrap(), b.wait().unwrap());
    let read = |c: &mut std::process::Child| {
        use std::io::Read;
        let mut s = String::new();
        c.stdout.take().unwrap().read_to_string(&mut s).unwrap();
        c.stderr.take().unwrap().read_to_string(&mut s).unwrap();
        s
    };
    let (ta, tb) = (read(&mut a), read(&mut b));
    assert!(oa.success(), "{ta}");
    assert!(ob.success(), "{tb}");
    // A module's writer leaves the root outputs, once said.
    assert!(ta.contains("root outputs were not stored"), "{ta}");
    let b_id = {
        let now = id_of(&env, "team_b").await[0]["id"].clone();
        assert_eq!(now, b_id, "terraform_data keeps its id on an input change");
        now
    };

    // A scoped writer replaces its own resource: the new object is saved, not left errored.
    let o = cli.run(
        &urls[0].1,
        &[
            "apply",
            "-auto-approve",
            "-replace=module.team_a.terraform_data.r",
            "-target",
            "module.team_a",
        ],
    );
    assert!(o.status.success(), "{}", text(&o));
    let after = env.rows("SELECT count(*) AS n FROM resource_history WHERE address = 'module.team_a.terraform_data.r' AND action = 'replace-create'").await;
    assert_eq!(after, vec![json!({"n": 1})], "{}", text(&o));
    // Team A applying team B's change: refused before any provider apply.
    cli.set("team_b", "v3");
    let o = cli.run(
        &urls[0].1,
        &["apply", "-auto-approve", "-target", "module.team_b"],
    );
    assert!(!o.status.success(), "{}", text(&o));
    assert!(
        text(&o).contains("may not write module.team_b.terraform_data.r"),
        "{}",
        text(&o)
    );
    let input = env.rows("SELECT attributes_json->>'input' AS i, attributes_json->>'id' AS id FROM resources WHERE address = 'module.team_b.terraform_data.r'").await;
    assert!(
        input[0]["i"].as_str().unwrap().contains("\"v2\""),
        "not applied: {input:?}"
    );
    assert_eq!(input[0]["id"], b_id);
    let refused = env
        .rows(&format!(
            "SELECT status, error_code FROM runs WHERE db_user = '{}' AND status = 'refused'",
            urls[0].0
        ))
        .await;
    assert_eq!(
        refused,
        vec![json!({"status": "refused", "error_code": "write_not_permitted"})]
    );
    let o = cli.run(
        &urls[0].1,
        &["state", "rm", "module.team_b.terraform_data.r"],
    );
    assert!(
        !o.status.success() && text(&o).contains("may not write"),
        "{}",
        text(&o)
    );
    // The JSON error carries the code.
    let o = cli.run(
        &urls[0].1,
        &["state", "rm", "module.team_b.terraform_data.r", "-json"],
    );
    assert!(
        String::from_utf8_lossy(&o.stdout).contains("write_not_permitted"),
        "{}",
        text(&o)
    );
    // Raw SQL with team A's login.
    let pool = PgPool::connect(&with_path(&urls[0].1, &env.schema))
        .await
        .unwrap();
    for q in ["DELETE FROM resources", "UPDATE resource_history SET action = 'x'", "INSERT INTO runs (id, workspace_id, started_at, operation) VALUES ('x', 'y', now(), 'apply')"] {
        assert_eq!(sql(&pool, q).await, "42501", "{q}");
    }
    let users = env.rows("SELECT DISTINCT db_user FROM runs WHERE operation = 'apply' AND status = 'succeeded' ORDER BY 1").await;
    let mut want: Vec<Value> = vec![
        json!({"db_user": "oxid"}),
        json!({"db_user": urls[0].0}),
        json!({"db_user": urls[1].0}),
    ];
    want.sort_by_key(|v| v.to_string());
    let mut users = users;
    users.sort_by_key(|v| v.to_string());
    assert_eq!(users, want);
    // A writer cannot set up roles, and SQLite has none.
    let o = cli.run(&urls[0].1, &["state", "setup-roles", "-auto-approve"]);
    assert!(
        !o.status.success() && text(&o).contains("administrators"),
        "{}",
        text(&o)
    );
    env.drop().await;
}

/// Run identity is the login: while a writer's apply runs, its locks name its login;
/// afterwards its run and history rows do, whatever the environment claims.
#[tokio::test]
async fn e2e_identity_is_the_login() {
    let Some(env) = Env::new().await else { return };
    let cli = Cli::new(&env.schema);
    std::fs::write(
        cli.dir.path().join("team_a").join("main.tf"),
        // About 6 s: `cmd /C` has no sleep on Windows (ping waits a second per echo).
        format!(
            "{MODULE}\nresource \"terraform_data\" \"slow\" {{\n  input = var.value\n  provisioner \"local-exec\" {{\n    command = \"{}\"\n  }}\n}}\n",
            if cfg!(windows) { "ping -n 7 127.0.0.1 > NUL" } else { "sleep 6" }
        ),
    )
    .unwrap();
    let admin = env.url.clone();
    ok(cli.run(&admin, &["init"]));
    ok(cli.run(&admin, &["state", "setup-roles", "-auto-approve"]));
    let role = env.role("ci_team_a");
    env.roles.lock().unwrap().push(role.clone());
    ok(cli
        .cmd(
            &admin,
            &[
                "state",
                "grant-writer",
                &role,
                "-login",
                "-workspace",
                "*",
                "-module",
                "module.team_a",
            ],
        )
        .env("OXID_WRITER_PASSWORD", pw())
        .output()
        .unwrap());
    let url = url_as(&env.url, &role, &pw());
    let mut child = cli
        .cmd(
            &url,
            &["apply", "-auto-approve", "-target", "module.team_a"],
        )
        .env("OXID_AGENT_ID", "team-b-bot")
        .env("USER", "alice")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut seen = Vec::new();
    for _ in 0..100 {
        seen = env
            .rows("SELECT DISTINCT db_role FROM resource_locks")
            .await;
        if !seen.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert_eq!(seen, vec![json!({"db_role": role})]);
    let status = child.wait().unwrap();
    let mut err = String::new();
    std::io::Read::read_to_string(&mut child.stderr.take().unwrap(), &mut err).unwrap();
    assert!(status.success(), "{err}");
    let runs = env
        .rows("SELECT db_user, agent_id FROM runs WHERE operation = 'apply'")
        .await;
    assert_eq!(
        runs,
        vec![json!({"db_user": role, "agent_id": "team-b-bot"})]
    );
    let history = env
        .rows("SELECT DISTINCT db_user FROM resource_history")
        .await;
    assert_eq!(history, vec![json!({"db_user": role})]);
    env.drop().await;
}

/// Upgrade (design 0008, 22.15): a PostgreSQL schema written by the released 0.10.0 binary
/// (`OXID_TEST_OXID_010`, skipped when unset) migrates to 13 by `state migrate` and plans no changes with
/// one login; setup-roles then enforces, a writer applies, and 0.10.0 is refused.
#[tokio::test]
async fn e2e_upgrade_from_0_10() {
    let Ok(old) = std::env::var("OXID_TEST_OXID_010") else {
        eprintln!("skipped: OXID_TEST_OXID_010 unset (the path of the released 0.10.0 binary)");
        return;
    };
    let Some(env) = Env::new_empty().await else {
        return;
    };
    let cli = Cli::new(&env.schema);
    let admin = env.url.clone();
    let run_old = |args: &[&str]| {
        cli_command(&old, cli.dir.path(), &admin, &env.schema, args)
            .output()
            .unwrap()
    };
    ok(run_old(&["init"]));
    ok(run_old(&["apply", "-auto-approve"]));
    // A plan runs no DDL on PostgreSQL: it refuses the pending migrations until the owner
    // runs `state migrate`.
    let o = cli.run(&admin, &["plan"]);
    assert!(
        !o.status.success() && text(&o).contains("oxid state migrate"),
        "{}",
        text(&o)
    );
    ok(cli.run(&admin, &["state", "migrate"]));
    let o = ok(cli.run(&admin, &["plan", "-detailed-exitcode"]));
    assert!(text(&o).contains("No changes"), "{}", text(&o));
    let versions = env
        .rows("SELECT array_agg(version ORDER BY version) AS v FROM schema_migrations")
        .await;
    assert_eq!(
        versions[0]["v"].as_array().unwrap().last(),
        Some(&json!(13))
    );
    ok(cli.run(&admin, &["state", "setup-roles", "-auto-approve"]));
    let role = env.role("w");
    env.roles.lock().unwrap().push(role.clone());
    ok(cli
        .cmd(
            &admin,
            &["state", "grant-writer", &role, "-login", "-workspace", "*"],
        )
        .env("OXID_WRITER_PASSWORD", pw())
        .output()
        .unwrap());
    cli.set("team_a", "v2");
    let url = url_as(&env.url, &role, &pw());
    ok(cli.run(&url, &["apply", "-auto-approve"]));
    let o = run_old(&["plan"]);
    assert!(
        !o.status.success() && text(&o).contains("newer"),
        "{}",
        text(&o)
    );
    env.drop().await;
}

impl Env {
    /// As [`Env::new`] without creating the tables (an older binary does).
    async fn new_empty() -> Option<Env> {
        let env = Env::new().await?;
        sqlx::query(&format!("DROP SCHEMA {} CASCADE", env.schema))
            .execute(&PgPool::connect(&env.url).await.unwrap())
            .await
            .unwrap();
        Some(env)
    }
}

fn vcs(dir: &Path, args: &[&str]) -> String {
    let o = Command::new("git")
        .current_dir(dir)
        .args([
            "-c",
            "user.email=t@example.com",
            "-c",
            "user.name=t",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .unwrap();
    assert!(o.status.success(), "{args:?}: {}", text(&o));
    String::from_utf8_lossy(&o.stdout).trim().to_string()
}

/// A whole-workspace writer with the pin right (a CI login): its applies store the root
/// outputs, an outputs-only change is saved in a run of its own, the pin it set advances to
/// each commit it wholly applies, and its destroy clears the outputs: every write in its own
/// run, under its own locks.
#[tokio::test]
async fn e2e_whole_workspace_writer() {
    let Some(env) = Env::new().await else { return };
    let cli = Cli::new(&env.schema);
    let dir = cli.dir.path();
    vcs(dir, &["init", "-q"]);
    vcs(dir, &["add", "."]);
    vcs(dir, &["commit", "-qm", "one"]);
    let admin = env.url.clone();
    ok(cli.run(&admin, &["init"]));
    ok(cli.run(&admin, &["state", "setup-roles", "-auto-approve"]));
    let role = env.role("ci");
    env.roles.lock().unwrap().push(role.clone());
    ok(cli
        .cmd(
            &admin,
            &[
                "state",
                "grant-writer",
                &role,
                "-login",
                "-workspace",
                "default",
                "-pin",
            ],
        )
        .env("OXID_WRITER_PASSWORD", pw())
        .output()
        .unwrap());
    let url = url_as(&env.url, &role, &pw());
    ok(cli.run(&url, &["workspace", "pin", "HEAD", "-advance"]));
    let o = ok(cli.run(&url, &["apply", "-auto-approve"]));
    assert!(!text(&o).contains("not stored"), "{}", text(&o));
    let outputs = env.rows("SELECT output_name FROM resource_outputs").await;
    assert_eq!(outputs, vec![json!({"output_name": "a"})]);
    // An outputs-only change.
    let main = std::fs::read_to_string(dir.join("main.tf")).unwrap();
    std::fs::write(
        dir.join("main.tf"),
        format!("{main}\noutput \"b\" {{\n  value = \"b\"\n}}\n"),
    )
    .unwrap();
    vcs(dir, &["commit", "-qam", "two"]);
    ok(cli.run(&url, &["apply", "-auto-approve"]));
    let outputs = env
        .rows("SELECT output_name FROM resource_outputs ORDER BY 1")
        .await;
    assert_eq!(
        outputs,
        vec![json!({"output_name": "a"}), json!({"output_name": "b"})]
    );
    // A change, committed: the pin follows it.
    cli.set("team_a", "v2");
    vcs(dir, &["commit", "-qam", "three"]);
    let head = vcs(dir, &["rev-parse", "HEAD"]);
    let o = ok(cli.run(&url, &["apply", "-auto-approve"]));
    assert!(text(&o).contains("pin advanced"), "{}", text(&o));
    let pin = env.rows("SELECT pin_commit FROM workspaces").await;
    assert_eq!(pin[0]["pin_commit"], head);
    ok(cli.run(&url, &["workspace", "unpin"]));
    ok(cli.run(&url, &["destroy", "-auto-approve"]));
    assert!(env
        .rows("SELECT 1 AS x FROM resource_outputs")
        .await
        .is_empty());
    assert!(env.rows("SELECT 1 AS x FROM resources").await.is_empty());
    let users = env.rows("SELECT DISTINCT db_user FROM runs").await;
    assert_eq!(users, vec![json!({"db_user": role})]);
    let running = env
        .rows("SELECT id FROM runs WHERE status = 'running'")
        .await;
    assert!(running.is_empty(), "{running:?}");
    env.drop().await;
}

/// A row moved away and back: each history row once.
#[tokio::test]
async fn history_follows_a_round_trip_once() {
    let Some(env) = Env::new().await else { return };
    let ws = env.admin.create_workspace("default").await.unwrap();
    env.admin.lock_all(&ws).await;
    let (a, b) = ("terraform_data.a", "terraform_data.b");
    let v = env
        .admin
        .upsert_resource_checked(&row(&ws, a), None, h())
        .await
        .unwrap();
    env.admin
        .record_resource_history(&ws, a, "create", None, None, h())
        .await
        .unwrap();
    let mv = |from: &str, to: &str, v: i64| Move {
        from: from.into(),
        to: to.into(),
        expected_version: v,
        revision: None,
    };
    let v = env
        .admin
        .move_resources(&ws, &[mv(a, b, v)], h())
        .await
        .unwrap()[0];
    env.admin
        .move_resources(&ws, &[mv(b, a, v)], h())
        .await
        .unwrap();
    let got: Vec<(String, String)> = (env.admin.get_resource_history(&ws, a, 10).await.unwrap())
        .into_iter()
        .map(|h| (h.address, h.action))
        .collect();
    let want =
        [(a, "move"), (b, "move"), (a, "create")].map(|(x, y)| (x.to_string(), y.to_string()));
    assert_eq!(got, want);
    env.drop().await;
}

/// The managed-database recipe: an administrator that is not a superuser (CREATEROLE, and the
/// owner of oxid's tables) runs setup-roles, and its writers are enforced.
#[tokio::test]
async fn setup_roles_by_a_createrole_admin() {
    let Some(env) = Env::new_empty().await else {
        return;
    };
    let admin = env.role("adm");
    env.roles.lock().unwrap().push(admin.clone());
    env.exec(&format!(
        "CREATE ROLE {admin} LOGIN CREATEROLE PASSWORD '{}'",
        pw()
    ))
    .await;
    env.exec(&format!(
        "CREATE SCHEMA {} AUTHORIZATION {admin}",
        env.schema
    ))
    .await;
    let a = env.login(&admin, &pw()).await;
    a.backend.initialize().await.unwrap();
    let ws = a.backend.create_workspace("prod").await.unwrap();
    a.backend.upsert(&row(&ws, B)).await.unwrap();
    let done = a.backend.setup_roles().await.unwrap();
    assert_eq!(done.owner_role, env.owner());
    assert!(
        done.bypass_logins.contains(&admin),
        "{:?}",
        done.bypass_logins
    );
    let w = env.role("w_a");
    env.roles.lock().unwrap().push(w.clone());
    a.backend
        .grant_writer(&w, &module("module.team_a", "prod"), Some(&pw()), false)
        .await
        .unwrap();
    let w = env.login(&w, &pw()).await;
    w.backend.initialize().await.unwrap();
    w.backend.start_run(&ws, "apply", 0, &prov()).await.unwrap();
    let e = w
        .backend
        .acquire_locks(&ws, &[B.to_string()], process_holder(), 60)
        .await
        .unwrap_err();
    assert_eq!(code(&e), "write_not_permitted", "{e:#}");
    assert_eq!(sql(&w.pool, "DELETE FROM resources").await, "42501");
    // The administrator still writes, as a member of the owner role.
    a.backend.upsert(&row(&ws, A)).await.unwrap();
    env.drop().await;
}

/// The security review's attacks (design 0008, 22.13: function bugs are privilege escalation).
#[tokio::test]
async fn security_review_attacks_are_refused() {
    let Some(m) = Matrix::new().await else { return };
    let ra = row(&m.prod, A);
    // An older snapshot cannot vouch for a lock or a scope: READ COMMITTED only.
    let mut conn = m.w_all.pool.acquire().await.unwrap();
    for level in ["REPEATABLE READ", "SERIALIZABLE"] {
        sqlx::raw_sql(&format!("BEGIN ISOLATION LEVEL {level}"))
            .execute(&mut *conn)
            .await
            .unwrap();
        let q = format!(
            "SELECT * FROM {}('{}', ARRAY['__workspace__'], 'hx', 'run', 60, NULL)",
            m.env.f("oxid_lock"),
            m.prod
        );
        let e = sqlx::raw_sql(&q).execute(&mut *conn).await.unwrap_err();
        let code = e
            .as_database_error()
            .and_then(|d| d.code())
            .unwrap()
            .into_owned();
        assert_eq!(code, "OXW04", "{level}");
        sqlx::raw_sql("ROLLBACK").execute(&mut *conn).await.unwrap();
    }
    drop(conn);
    // The history action is the write's: no `delete` row for an upsert, no `update` for a delete.
    let run = m.run(&m.w_a, "ha").await;
    m.lock(&m.w_a, "ha", &[A]).await;
    let mut op = upsert(&ra, json!("any"));
    op["history_action"] = json!("delete");
    assert_eq!(
        m.commit(&m.w_a, Some(&run), "ha", json!([op])).await,
        "OXW04"
    );
    let del = json!([{"op": "change", "address": A, "write": "delete", "expected": "any", "history_action": "update"}]);
    assert_eq!(m.commit(&m.w_a, Some(&run), "ha", del).await, "OXW04");
    // A writer's run times are the server's, and a run id history already names is not reused.
    let id = uuid::Uuid::new_v4().to_string();
    let r = json!({"id": id, "status": "running", "operation": "apply", "holder": "ht", "started_at": "2001-01-01T00:00:00Z"});
    let begin = format!(
        "SELECT {}('{}', {})",
        m.env.f("oxid_begin_run"),
        m.prod,
        lit(&r)
    );
    assert_eq!(sql(&m.w_a.pool, &begin).await, "ok");
    let at = m
        .env
        .rows(&format!(
            "SELECT started_at > now() - interval '1 hour' AS fresh FROM runs WHERE id = '{id}'"
        ))
        .await;
    assert_eq!(at[0]["fresh"], json!(true));
    let finish = format!(
        "SELECT {}('{id}', 'succeeded', 0, 0, NULL, NULL, '2001-01-01')",
        m.env.f("oxid_finish_run")
    );
    assert_eq!(sql(&m.w_a.pool, &finish).await, "ok");
    let at = m
        .env
        .rows(&format!(
            "SELECT completed_at > now() - interval '1 hour' AS fresh FROM runs WHERE id = '{id}'"
        ))
        .await;
    assert_eq!(at[0]["fresh"], json!(true));
    assert_eq!(
        m.commit(&m.w_a, Some(&run), "ha", json!([upsert(&ra, json!("any"))]))
            .await,
        "ok"
    );
    m.env
        .exec(&format!("DELETE FROM runs WHERE id = '{run}'"))
        .await;
    let reuse = json!({"id": run, "status": "running", "operation": "apply", "holder": "ha", "config_commit": "f".repeat(40)});
    let begin = format!(
        "SELECT {}('{}', {})",
        m.env.f("oxid_begin_run"),
        m.prod,
        lit(&reuse)
    );
    assert_eq!(sql(&m.w_a.pool, &begin).await, "OXW04");
    for bad in ["finished", "runnin", "running"] {
        let q = format!(
            "SELECT {}('{id}', '{bad}', 0, 0, NULL, NULL, now())",
            m.env.f("oxid_finish_run")
        );
        assert_eq!(sql(&m.w_a.pool, &q).await, "OXW04", "{bad}");
    }
    // An outputs op without "op" is no clear; a root-only scope covers no module's outputs.
    let root = m.env.writer("w_root", module("", "prod")).await;
    let run_root = m.run(&root, "hr").await;
    m.lock(&root, "hr", &["terraform_data.r"]).await;
    m.env
        .exec(&format!(
            "INSERT INTO resource_outputs VALUES ('o1', '{}', '.x', 'o', '1', false)",
            m.prod
        ))
        .await;
    for ops in [
        json!([{"module_path": ".x"}]),
        json!([{"op": "clear", "module_path": ".x"}]),
    ] {
        let q = format!(
            "SELECT {}('{}', '{run_root}', 'hr', false, {})",
            m.env.f("oxid_set_outputs"),
            m.prod,
            lit(&ops)
        );
        assert!(
            ["OXW01", "OXW04"].contains(&sql(&root.pool, &q).await.as_str()),
            "{ops}"
        );
    }
    assert_eq!(
        m.env
            .rows("SELECT 1 AS x FROM resource_outputs")
            .await
            .len(),
        1
    );
    m.drop().await;
}

/// setup-roles adopts nothing it did not make: a function named like oxid's, or a trigger on
/// an oxid table, made before it would run as the owner role.
#[tokio::test]
async fn setup_roles_refuses_planted_objects() {
    let Some(env) = Env::new().await else { return };
    let s = env.schema.clone();
    // Planted by another login that could create in the schema before setup-roles.
    let planter = env.role("planter");
    env.roles.lock().unwrap().push(planter.clone());
    env.exec(&format!(
        "CREATE ROLE {planter}; GRANT USAGE, CREATE ON SCHEMA {s} TO {planter}; GRANT TRIGGER ON {s}.resource_locks TO {planter}"
    ))
    .await;
    for (plant, drop) in [
        (
            format!("CREATE FUNCTION {s}.oxid_zz_backdoor() RETURNS int LANGUAGE sql AS 'SELECT 1'"),
            format!("DROP FUNCTION {s}.oxid_zz_backdoor()"),
        ),
        (
            format!("CREATE FUNCTION {s}.oxid_commit(x int) RETURNS int LANGUAGE sql AS 'SELECT 1'"),
            format!("DROP FUNCTION {s}.oxid_commit(int)"),
        ),
        (
            format!(
                "CREATE FUNCTION {s}.t() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END';
                 CREATE TRIGGER planted BEFORE INSERT ON {s}.resource_locks FOR EACH ROW EXECUTE FUNCTION {s}.t()"
            ),
            format!("DROP TRIGGER planted ON {s}.resource_locks; DROP FUNCTION {s}.t()"),
        ),
    ] {
        env.exec(&format!("BEGIN; SET LOCAL ROLE {planter}; {plant}; COMMIT")).await;
        let e = env.admin.setup_roles().await.unwrap_err();
        assert!(format!("{e:#}").contains("did not make"), "{plant}: {e:#}");
        assert!(env.rows("SELECT 1 AS x FROM enforcement").await.is_empty(), "nothing changed");
        env.exec(&drop).await;
    }
    // Scope rows written before setup-roles do not survive it.
    let stale = env.role("stale");
    env.roles.lock().unwrap().push(stale.clone());
    env.exec(&format!("CREATE ROLE {stale}")).await;
    env.exec(&format!("INSERT INTO writer_scopes (role_oid, role_name, workspace_glob, can_pin) VALUES ('{stale}'::regrole, '{stale}', '*', true)")).await;
    let done = env.admin.setup_roles().await.unwrap();
    assert!(
        done.notes
            .iter()
            .any(|n| n.contains("Removed 1 writer scope")),
        "{:?}",
        done.notes
    );
    assert!(env
        .rows("SELECT 1 AS x FROM writer_scopes")
        .await
        .is_empty());
    env.drop().await;
}

/// An encrypted workspace (full mode) with a scoped writer: the writer applies its module with
/// the passphrase and its values are stored sealed; without the passphrase it is refused; the
/// key table and re-encryption are the administrator's (a writer's `rekey` is refused, the
/// administrator's works, and the writer applies again after it).
#[tokio::test]
async fn e2e_scoped_writer_on_an_encrypted_workspace() {
    let Some(env) = Env::new().await else { return };
    let cli = Cli::new(&env.schema);
    let admin = env.url.clone();
    let pass = [
        ("OXID_STATE_PASSPHRASE", "correct-horse-battery-staple-9"),
        ("OXID_STATE_ENCRYPTION_MODE", "full"),
        ("OXID_TEST_PBKDF2_ROUNDS", "1000"),
    ];
    let run = |url: &str, args: &[&str], with_key: bool| {
        let mut c = cli.cmd(url, args);
        if with_key {
            c.envs(pass);
        }
        c.output().unwrap()
    };
    ok(run(&admin, &["init"], true));
    ok(run(&admin, &["apply", "-auto-approve"], true));
    ok(cli.run(&admin, &["state", "setup-roles", "-auto-approve"]));
    let role = env.role("enc_a");
    env.roles.lock().unwrap().push(role.clone());
    let mut c = cli.cmd(
        &admin,
        &[
            "state",
            "grant-writer",
            &role,
            "-login",
            "-workspace",
            "default",
            "-module",
            "module.team_a",
        ],
    );
    ok(c.env("OXID_WRITER_PASSWORD", pw()).output().unwrap());
    let writer = url_as(&env.url, &role, &pw());

    let plain = "SELECT attributes_json::text AS a FROM resources WHERE address = 'module.team_a.terraform_data.r'";
    cli.set("team_a", "secret-v2");
    ok(run(
        &writer,
        &["apply", "-auto-approve", "-target", "module.team_a"],
        true,
    ));
    let rows = env.rows(plain).await;
    let stored = rows[0]["a"].as_str().unwrap();
    assert!(
        stored.contains("oxenc:1:") && !stored.contains("secret-v2"),
        "{stored}"
    );
    let history = env
        .rows("SELECT attributes_json::text AS a FROM resource_history WHERE attributes_json::text LIKE '%secret-v2%'")
        .await;
    assert!(history.is_empty(), "{history:?}");
    let shown = ok(run(
        &writer,
        &["state", "show", "module.team_a.terraform_data.r"],
        true,
    ));
    assert!(text(&shown).contains("secret-v2"), "{}", text(&shown));

    // Without the key: refused, nothing written.
    let o = run(&writer, &["plan"], false);
    assert!(!o.status.success(), "{}", text(&o));
    assert!(text(&o).contains("encryption"), "{}", text(&o));

    // Keys and re-encryption are the administrator's.
    let o = run(
        &writer,
        &["state", "encryption", "rekey", "-auto-approve"],
        true,
    );
    assert!(!o.status.success(), "{}", text(&o));
    assert!(text(&o).contains("administrator"), "{}", text(&o));
    // A new data key under a new passphrase; the writer then uses that one.
    let new_pass = "correct-horse-battery-staple-10";
    let with_new = |url: &str, args: &[&str]| {
        let mut c = cli.cmd(url, args);
        c.envs(pass).env("OXID_STATE_PASSPHRASE", new_pass);
        c.output().unwrap()
    };
    let mut c = cli.cmd(&admin, &["state", "encryption", "rekey", "-auto-approve"]);
    ok(c.envs(pass)
        .env("OXID_STATE_OLD_PASSPHRASE", pass[0].1)
        .env("OXID_STATE_PASSPHRASE", new_pass)
        .output()
        .unwrap());
    let rows = env.rows(plain).await;
    assert_ne!(rows[0]["a"].as_str().unwrap(), stored, "rekey re-encrypts");
    cli.set("team_a", "secret-v3");
    ok(with_new(
        &writer,
        &["apply", "-auto-approve", "-target", "module.team_a"],
    ));
    let shown = ok(with_new(
        &writer,
        &["state", "show", "module.team_a.terraform_data.r"],
    ));
    assert!(text(&shown).contains("secret-v3"), "{}", text(&shown));
    env.drop().await;
}

/// Writers' refusals are coded and come before any provider call: the provider list needs a
/// whole-workspace scope; setup-query-role and a login left with no table privileges say what
/// they are (not "migration required", not a raw permission error).
#[tokio::test]
async fn refusals_are_coded() {
    let Some(m) = Matrix::new().await else { return };
    let register = |ws: &str| {
        format!(
            "SELECT {}('{}', '{ws}', 'hashicorp/aws', '6.0.0')",
            m.env.f("oxid_register_provider"),
            uuid::Uuid::new_v4()
        )
    };
    assert_eq!(sql(&m.w_a.pool, &register(&m.prod)).await, "OXW01");
    assert_eq!(sql(&m.w_all.pool, &register(&m.prod)).await, "ok");
    let e = m.w_star.backend.setup_query_role(None).await.unwrap_err();
    assert_eq!(code(&e), "write_not_permitted", "{e:#}");
    // A login that held DML before setup-roles (revoked since): its schema USAGE stays.
    let old = m.env.role("old_dml");
    m.env.roles.lock().unwrap().push(old.clone());
    m.env
        .exec(&format!(
            "CREATE ROLE {old} LOGIN PASSWORD '{}'; GRANT USAGE ON SCHEMA {} TO {old}",
            pw(),
            m.env.schema
        ))
        .await;
    let w = m.env.login(&old, &pw()).await;
    let e = w.backend.initialize().await.unwrap_err();
    assert_eq!(code(&e), "write_not_permitted", "{e:#}");
    assert!(format!("{e:#}").contains("grant-writer"), "{e:#}");
    m.drop().await;
}

/// A writer applying to a new workspace with a key configured: making the key is an
/// administrator's, so it is refused before planning, with the reason recorded.
#[tokio::test]
async fn e2e_writer_on_a_new_encrypted_workspace() {
    let Some(env) = Env::new().await else { return };
    let cli = Cli::new(&env.schema);
    let admin = env.url.clone();
    ok(cli.run(&admin, &["init"]));
    ok(cli.run(&admin, &["state", "setup-roles", "-auto-approve"]));
    let role = env.role("new_ws");
    env.roles.lock().unwrap().push(role.clone());
    let mut c = cli.cmd(
        &admin,
        &["state", "grant-writer", &role, "-login", "-workspace", "*"],
    );
    ok(c.env("OXID_WRITER_PASSWORD", pw()).output().unwrap());
    let writer = url_as(&env.url, &role, &pw());
    ok(cli.run(&writer, &["workspace", "new", "staging"]));
    let o = cli
        .cmd(&writer, &["apply", "-auto-approve"])
        .env("OXID_WORKSPACE", "staging")
        .env("OXID_STATE_PASSPHRASE", "correct-horse-battery-staple-9")
        .env("OXID_TEST_PBKDF2_ROUNDS", "1000")
        .output()
        .unwrap();
    assert!(!o.status.success(), "{}", text(&o));
    assert!(text(&o).contains("encryption keys"), "{}", text(&o));
    assert!(
        !text(&o).contains("Creating"),
        "refused before any provider call: {}",
        text(&o)
    );
    let refused = env
        .rows("SELECT r.error_code, r.error_message <> '' AS said FROM runs r JOIN workspaces w ON w.id = r.workspace_id WHERE w.name = 'staging'")
        .await;
    assert_eq!(
        refused,
        vec![json!({"error_code": "write_not_permitted", "said": true})]
    );
    assert!(env.rows("SELECT 1 AS x FROM resources").await.is_empty());
    env.drop().await;
}

/// A plan-only login (`grant-writer -plan-only`, #54): it inits and runs `plan -out` (its run
/// row under its own login), and the database refuses its apply, `state rm`, import, lock and
/// commit; `grant-writer` without `-workspace` is an error; `writers` marks it plan-only and
/// `revoke-writer` takes its plan right away.
#[tokio::test]
async fn e2e_plan_only_login() {
    let Some(env) = Env::new().await else { return };
    let cli = Cli::new(&env.schema);
    let dir = cli.dir.path();
    let admin = env.url.clone();
    ok(cli.run(&admin, &["init"]));
    ok(cli.run(&admin, &["apply", "-auto-approve"]));
    ok(cli.run(&admin, &["workspace", "new", "imp"]));
    ok(cli.run(&admin, &["workspace", "select", "default"]));
    ok(cli.run(&admin, &["state", "setup-roles", "-auto-approve"]));
    let role = env.role("plan");
    let planners = oxid::state::postgres::roles::planners_role_name(&env.database, &env.schema);
    env.roles.lock().unwrap().extend([role.clone(), planners]);
    let grant = |args: &[&str]| {
        let mut all = vec!["state", "grant-writer", &role];
        all.extend(args);
        cli.cmd(&admin, &all)
            .env("OXID_WRITER_PASSWORD", pw())
            .output()
            .unwrap()
    };
    let o = grant(&["-login", "-plan-only"]);
    assert!(!o.status.success(), "{}", text(&o));
    assert!(text(&o).contains("-workspace is required"), "{}", text(&o));
    ok(grant(&["-login", "-plan-only", "-workspace", "default"]));
    ok(grant(&["-existing", "-plan-only", "-workspace", "imp"]));
    // One kind per role: no writer scope on a plan-only role.
    let o = grant(&["-existing", "-workspace", "default"]);
    assert!(text(&o).contains("plan-only already"), "{}", text(&o));
    let w = ok(cli.run(&admin, &["state", "writers", "-json"]));
    let doc: Value = serde_json::from_slice(&w.stdout).unwrap();
    let scopes = doc["scopes"].as_array().unwrap();
    assert_eq!(scopes.len(), 2, "{doc}");
    assert!(scopes.iter().all(|s| s["plan_only"] == true), "{doc}");
    // A setup-roles re-run keeps the plan login's grants.
    ok(cli.run(&admin, &["state", "setup-roles", "-auto-approve"]));

    let plan = url_as(&env.url, &role, &pw());
    let before = env
        .rows("SELECT address, attributes_json FROM resources ORDER BY 1")
        .await;
    ok(cli.run(&plan, &["init"]));
    cli.set("team_a", "v2");
    ok(cli.run(&plan, &["plan", "-out", "p.tfplan"]));
    let runs = env
        .rows(&format!(
            "SELECT operation, status FROM runs WHERE db_user = '{role}' AND operation <> 'import'"
        ))
        .await;
    // (init's "nothing imported" run row is the other one.)
    assert_eq!(
        runs,
        vec![json!({"operation": "plan", "status": "succeeded"})]
    );
    for args in [
        &["apply", "p.tfplan"][..],
        &["apply", "-auto-approve"],
        &["state", "rm", "module.team_b.terraform_data.r"],
    ] {
        let o = cli.run(&plan, args);
        assert!(!o.status.success(), "{args:?}: {}", text(&o));
        // Refused by the server: the login may not run the lock function.
        let t = text(&o);
        assert!(
            t.contains("permission denied for function"),
            "{args:?}: {t}"
        );
    }
    let tfstate = r#"{"version":4,"terraform_version":"1.5.7","serial":1,"lineage":"l","outputs":{},"resources":[
  {"mode":"managed","type":"terraform_data","name":"x","provider":"provider[\"terraform.io/builtin/terraform\"]","instances":[{"schema_version":0,"attributes":{"id":"i1","input":null,"output":null,"triggers_replace":null}}]}]}"#;
    std::fs::write(dir.join("x.tfstate"), tfstate).unwrap();
    let o = cli
        .cmd(&plan, &["import", "tfstate", "x.tfstate"])
        .env("OXID_WORKSPACE", "imp")
        .output()
        .unwrap();
    assert!(!o.status.success(), "{}", text(&o));
    assert!(
        text(&o).contains("permission denied for function"),
        "{}",
        text(&o)
    );
    assert_eq!(
        env.rows("SELECT address, attributes_json FROM resources ORDER BY 1")
            .await,
        before,
        "nothing written"
    );
    // The server refuses the write functions themselves.
    let w = env.login(&role, &pw()).await;
    let ws = env
        .rows("SELECT id FROM workspaces WHERE name = 'default'")
        .await[0]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let lock = format!(
        "SELECT * FROM {}('{ws}', ARRAY['__workspace__'], 'h', 'apply', 60, '')",
        env.f("oxid_lock")
    );
    assert_eq!(sql(&w.pool, &lock).await, "42501");
    let commit = format!(
        "SELECT * FROM {}('{ws}', NULL, 'h', false, '[]'::jsonb)",
        env.f("oxid_commit")
    );
    assert_eq!(sql(&w.pool, &commit).await, "42501");
    assert_eq!(
        sql(&w.pool, &format!("DELETE FROM {}.resources", env.schema)).await,
        "42501"
    );
    w.pool.close().await;
    // Revoked: no plan right left.
    ok(cli.run(&admin, &["state", "revoke-writer", &role]));
    let o = cli.run(&plan, &["plan", "-out", "p2.tfplan"]);
    assert!(!o.status.success(), "{}", text(&o));
    let member = env
        .rows(&format!(
            "SELECT 1 AS x FROM pg_auth_members a JOIN pg_roles m ON m.oid = a.member \
             WHERE m.rolname = '{role}'"
        ))
        .await;
    assert!(member.is_empty(), "{member:?}");
    env.drop().await;
}

/// A plan-only group someone else made (here with a login) is never adopted: it would read
/// every table once granted (#54).
#[tokio::test]
async fn plan_only_refuses_a_planted_group() {
    let Some(env) = Env::new().await else { return };
    env.enforce().await;
    let planners = oxid::state::postgres::roles::planners_role_name(&env.database, &env.schema);
    env.roles.lock().unwrap().push(planners.clone());
    env.exec(&format!("CREATE ROLE {planners} LOGIN PASSWORD '{}'", pw()))
        .await;
    let spec = ScopeSpec {
        workspace: Some("default".into()),
        plan_only: true,
        ..Default::default()
    };
    let e = env
        .admin
        .grant_writer(&env.role("p"), &spec, None, false)
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("not one oxid made"), "{e:#}");
    let granted = env
        .rows(&format!(
            "SELECT 1 AS x FROM information_schema.role_table_grants WHERE grantee = '{planners}'"
        ))
        .await;
    assert!(granted.is_empty(), "{granted:?}");
    env.drop().await;
}

/// #173: after setup-roles, `oxid query` runs as the query role (granted EXECUTE on the views'
/// redaction function); a query role that can read `encryption_keys` is refused; an
/// enforcement row naming a role oxid does not make is refused before it reaches SQL.
#[tokio::test]
async fn query_role_and_enforcement_names_are_checked() {
    let Some(env) = Env::new().await else { return };
    env.enforce().await;
    env.admin.setup_query_role(None).await.unwrap();
    let q = env.admin.query_role().to_string();
    let rows = env
        .admin
        .query_raw("SELECT count(*) AS n FROM resources")
        .await
        .unwrap();
    assert_eq!(rows[0]["n"], 0);
    env.exec(&format!(
        "GRANT SELECT ON {}.encryption_keys TO {q}",
        env.schema
    ))
    .await;
    let e = env.admin.query_raw("SELECT 1 AS one").await.unwrap_err();
    assert!(format!("{e:#}").contains("cannot use yet"), "{e:#}");
    env.exec(&format!(
        "REVOKE SELECT ON {}.encryption_keys FROM {q}",
        env.schema
    ))
    .await;
    env.exec(&format!(
        "UPDATE {}.enforcement SET writers_role = 'oxid_writers_x; DROP TABLE runs'",
        env.schema
    ))
    .await;
    let e = env.admin.setup_query_role(None).await.unwrap_err();
    assert!(
        format!("{e:#}").contains("names roles oxid does not make"),
        "{e:#}"
    );
    env.exec(&format!(
        "UPDATE {}.enforcement SET writers_role = '{}'",
        env.schema,
        env.writers()
    ))
    .await;
    env.drop().await;
}

/// The lock holder these tests write as: every state write is fenced by its holder's locks
/// (this process's, which the writers' locks here are taken as).
#[allow(dead_code)]
fn h() -> &'static str {
    process_holder()
}

/// Writes that set a test up: each under a lock `h()` takes on the address for it (none when it
/// cannot, e.g. `h()` holds the workspace's), at the row's current version.
#[allow(dead_code)]
#[async_trait::async_trait]
trait TestWrites {
    async fn upsert(&self, r: &oxid::state::models::ResourceState) -> anyhow::Result<()>;
    async fn delete(&self, ws: &str, address: &str) -> anyhow::Result<()>;
    async fn journal(&self, op: &oxid::state::models::PendingOp) -> anyhow::Result<()>;
    /// `h()` takes the workspace's lock, with no expiry.
    async fn lock_all(&self, ws: &str);
}

#[async_trait::async_trait]
impl<T: oxid::state::backend::StateBackend + ?Sized> TestWrites for T {
    async fn upsert(&self, r: &oxid::state::models::ResourceState) -> anyhow::Result<()> {
        let address = std::slice::from_ref(&r.address);
        let lock = self
            .acquire_locks(&r.workspace_id, address, h(), 60)
            .await
            .ok();
        let version = self.get_resource_versions(&r.workspace_id, address).await?;
        let done = (self.upsert_resource_checked(r, version.get(&r.address).copied(), h())).await;
        if let Some(lock) = lock {
            let ids: Vec<String> = lock.into_iter().map(|l| l.lock_id).collect();
            self.release_locks(&ids).await?;
        }
        done.map(drop)
    }

    async fn delete(&self, ws: &str, address: &str) -> anyhow::Result<()> {
        let addresses = [address.to_string()];
        let lock = self.acquire_locks(ws, &addresses, h(), 60).await.ok();
        let version = self.get_resource_versions(ws, &addresses).await?;
        let done = match version.get(address) {
            Some(&v) => self.delete_resource_checked(ws, address, v, h()).await,
            None => Ok(()),
        };
        if let Some(lock) = lock {
            let ids: Vec<String> = lock.into_iter().map(|l| l.lock_id).collect();
            self.release_locks(&ids).await?;
        }
        done
    }

    async fn journal(&self, op: &oxid::state::models::PendingOp) -> anyhow::Result<()> {
        let address = std::slice::from_ref(&op.address);
        let lock = self
            .acquire_locks(&op.workspace_id, address, h(), 60)
            .await
            .ok();
        let done = self.add_pending_op(op, h()).await;
        if let Some(lock) = lock {
            let ids: Vec<String> = lock.into_iter().map(|l| l.lock_id).collect();
            self.release_locks(&ids).await?;
        }
        done
    }

    async fn lock_all(&self, ws: &str) {
        let all = [oxid::state::models::WORKSPACE_LOCK_ADDRESS.to_string()];
        self.acquire_locks(ws, &all, h(), 0).await.unwrap();
    }
}
