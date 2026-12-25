//! 0.11.2 hardening of the PostgreSQL state backend: the write functions installed again by a
//! newer oxid without a migration number (and older callers working against them), the checks
//! the functions make for every login, and the connection and migration settings. PostgreSQL
//! only: skipped without `OXID_TEST_PG_URL`, which must log in as a superuser (roles are made
//! and dropped). Each test has its own schema, `h112_a_pg_<tag>`, dropped at the end.

#![cfg(feature = "postgres")]

mod common;
#[path = "common/project.rs"]
mod project;

use oxid::state::backend::StateBackend;
use oxid::state::error::CommitUnknown;
use oxid::state::lock::process_holder;
use oxid::state::models::{BatchWrite, ChangeCommit, JournalClear, ResourceState, RowWrite};
use oxid::state::models::{RunProvenance, WORKSPACE_LOCK_ADDRESS};
use oxid::state::postgres::roles::{owner_role_name, writers_role_name, ScopeSpec};
use oxid::state::postgres::PostgresBackend;
use oxid::state::postgres_schema::{FUNCTIONS_COMMENT, PG_FUNCTIONS_VERSION};
use serde_json::{json, Value};
use sqlx::PgPool;

/// One test at a time: some set process environment variables the backend reads, and role DDL
/// of concurrent tests can collide.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn pw() -> String {
    static PW: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    PW.get_or_init(|| uuid::Uuid::new_v4().simple().to_string())
        .clone()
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
    pool: PgPool,
    roles: std::sync::Mutex<Vec<String>>,
    enforced: std::sync::atomic::AtomicBool,
}

struct Writer {
    backend: PostgresBackend,
    pool: PgPool,
}

impl Env {
    /// A schema with oxid's tables and functions at the latest version.
    async fn new() -> Option<Env> {
        let url = common::pg_url()?;
        let serial = SERIAL.lock().await;
        let tag = format!("h{}", &uuid::Uuid::new_v4().simple().to_string()[..10]);
        let schema = format!("h112_a_pg_{tag}");
        let admin = PostgresBackend::connect(&url, &schema).await.unwrap();
        admin.initialize().await.unwrap();
        let pool = small_pool(&with_path(&url, &schema)).await;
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
            pool,
            roles: Default::default(),
            enforced: Default::default(),
        })
    }

    fn role(&self, name: &str) -> String {
        format!("{}_{name}", self.tag)
    }

    /// `oxid state setup-roles`, then a writer login `name` with one scope.
    async fn writer(&self, name: &str, spec: ScopeSpec) -> Writer {
        if !self
            .enforced
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            self.admin.setup_roles().await.unwrap();
        }
        let role = self.role(name);
        self.roles.lock().unwrap().push(role.clone());
        self.admin
            .grant_writer(&role, &spec, Some(&pw()), false)
            .await
            .unwrap();
        self.login(&role).await
    }

    async fn login(&self, role: &str) -> Writer {
        let url = url_as(&self.url, role, &pw());
        Writer {
            backend: PostgresBackend::connect(&url, &self.schema).await.unwrap(),
            pool: small_pool(&with_path(&url, &self.schema)).await,
        }
    }

    async fn exec(&self, sql: &str) {
        sqlx::raw_sql(sql).execute(&self.pool).await.unwrap();
    }

    async fn scalar(&self, q: &str) -> Value {
        scalar(&self.pool, q).await
    }

    fn f(&self, name: &str) -> String {
        format!("{}.{name}", self.schema)
    }

    /// The bundle version `oxid_commit`'s comment records.
    async fn bundle_comment(&self) -> Value {
        self.scalar(&format!(
            "SELECT obj_description('{}.oxid_commit(text, text, text, boolean, jsonb)'::regprocedure, 'pg_proc')",
            self.schema
        ))
        .await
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
            writers_role_name(&self.database, &self.schema),
            owner_role_name(&self.database, &self.schema),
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

/// `q` as one statement: "ok", or its SQLSTATE.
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

async fn scalar(pool: &PgPool, q: &str) -> Value {
    sqlx::query_scalar::<_, Value>(&format!(
        "SELECT to_jsonb(t) -> 'v' FROM (SELECT ({q}) AS v) t"
    ))
    .fetch_one(pool)
    .await
    .unwrap()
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
    r.module_path = a.module.clone();
    r.status = "created".into();
    r.attributes_json = json!({"id": address}).to_string();
    r
}

fn whole(workspace: &str) -> ScopeSpec {
    ScopeSpec {
        workspace: Some(workspace.into()),
        ..Default::default()
    }
}

/// The comment this oxid's bundle records.
fn current_bundle() -> String {
    format!("{FUNCTIONS_COMMENT}{PG_FUNCTIONS_VERSION}")
}

fn lit(v: &Value) -> String {
    format!("'{}'::jsonb", v.to_string().replace('\'', "''"))
}

// ─── The function bundle (#42) ───

/// A database migrated by 0.11.1 (its functions, with no version recorded) gets this oxid's
/// bodies the first time this oxid connects, without a migration number.
#[tokio::test]
async fn test_new_function_bodies_reach_a_database_migrated_by_0_11_1() {
    let Some(env) = Env::new().await else { return };
    let s = env.schema.clone();
    // As 0.11.1 left it: its bodies, none of the newer overloads, no version.
    env.exec(&format!(
        "DROP FUNCTION {s}.oxid_set_outputs(text, text, text, boolean, jsonb, bigint);
         DROP FUNCTION {s}.oxid_reseal(text, text, jsonb);"
    ))
    .await;
    env.exec(&include_str!("fixtures/postgres_functions_0_11_1.sql").replace("@S@", &s))
        .await;
    env.exec(&format!(
        "COMMENT ON FUNCTION {s}.oxid_commit(text, text, text, boolean, jsonb) IS NULL"
    ))
    .await;
    let ws = env.admin.create_workspace("w").await.unwrap();
    let run = env.admin.start_run(&ws, "apply", 0, &prov()).await.unwrap();
    env.exec(&format!(
        "UPDATE runs SET status = 'crashed' WHERE id = '{run}'"
    ))
    .await;
    let finish = format!(
        "SELECT {}('{run}', 'succeeded', 0, 0, NULL, NULL, now())",
        env.f("oxid_finish_run")
    );
    // 0.11.1's body lets an unscoped login rewrite a crashed run.
    assert_eq!(sql(&env.pool, &finish).await, "ok");
    env.exec(&format!(
        "UPDATE runs SET status = 'crashed' WHERE id = '{run}'"
    ))
    .await;

    let next = PostgresBackend::connect(&env.url, &s).await.unwrap();
    // `state migrate --dry-run` can tell the update is due.
    assert_eq!(
        next.functions_update().await.unwrap(),
        Some((1, PG_FUNCTIONS_VERSION))
    );
    next.initialize().await.unwrap();
    assert_eq!(next.functions_update().await.unwrap(), None);
    assert_eq!(env.bundle_comment().await, json!(current_bundle()));
    assert_eq!(sql(&env.pool, &finish).await, "OXW03");
    assert_eq!(
        env.scalar(&format!("SELECT status FROM runs WHERE id = '{run}'"))
            .await,
        json!("crashed")
    );
    for f in [
        "oxid_set_outputs(text, text, text, boolean, jsonb, bigint)",
        "oxid_reseal(text, text, jsonb)",
    ] {
        assert_eq!(
            env.scalar(&format!("SELECT to_regprocedure('{s}.{f}') IS NOT NULL"))
                .await,
            json!(true),
            "{f}"
        );
    }
    env.drop().await;
}

/// The calls 0.11.0 and 0.11.1 make still work against this oxid's functions: the same
/// signatures, which keep their meaning.
#[tokio::test]
async fn test_0_11_1_calls_work_against_the_new_functions() {
    let Some(env) = Env::new().await else { return };
    let ws = env.admin.create_workspace("w").await.unwrap();
    let h = process_holder();
    // 0.11.0's import into an empty workspace sends `fresh`.
    let adopt = format!(
        "SELECT {}('{ws}', NULL, '{h}', 'lineage-1', 5, true)",
        env.f("oxid_adopt_lineage")
    );
    assert_eq!(sql(&env.pool, &adopt).await, "ok");
    assert_eq!(
        env.scalar(&format!(
            "SELECT jsonb_build_array(lineage, serial) FROM workspaces WHERE id = '{ws}'"
        ))
        .await,
        json!(["lineage-1", 5])
    );
    let set = json!([{"op": "set", "module_path": "", "name": "o", "value": "\"1\"",
                      "sensitive": false}]);
    let outputs = format!(
        "SELECT {}('{ws}', NULL, '{h}', false, {})",
        env.f("oxid_set_outputs"),
        lit(&set)
    );
    assert_eq!(sql(&env.pool, &outputs).await, "ok");
    let reseal = format!("SELECT {}('{ws}', '[]'::jsonb)", env.f("oxid_reseal"));
    assert_eq!(sql(&env.pool, &reseal).await, "ok");
    // 0.11.1 records a saved plan's run already succeeded, and sends its own end time.
    let plan = json!({"id": uuid::Uuid::new_v4().to_string(), "status": "succeeded",
                      "operation": "plan", "holder": h});
    let begin = format!("SELECT {}('{ws}', {})", env.f("oxid_begin_run"), lit(&plan));
    assert_eq!(sql(&env.pool, &begin).await, "ok");
    let run = env.admin.start_run(&ws, "apply", 0, &prov()).await.unwrap();
    let finish = format!(
        "SELECT {}('{run}', 'succeeded', 1, 0, NULL, NULL, now() - interval '1 day')",
        env.f("oxid_finish_run")
    );
    assert_eq!(sql(&env.pool, &finish).await, "ok");
    env.drop().await;
}

/// Two binaries starting together on a database with older functions: both open it, and the
/// bodies are installed under the migration lock (a later open leaves them as they are).
#[tokio::test]
async fn test_two_binaries_install_the_functions_once() {
    let Some(env) = Env::new().await else { return };
    let s = env.schema.clone();
    env.exec(&format!(
        "COMMENT ON FUNCTION {s}.oxid_commit(text, text, text, boolean, jsonb) IS NULL"
    ))
    .await;
    let a = PostgresBackend::connect(&env.url, &s).await.unwrap();
    let b = PostgresBackend::connect(&env.url, &s).await.unwrap();
    let (ra, rb) = tokio::join!(a.migrate(false), b.migrate(false));
    ra.unwrap();
    rb.unwrap();
    assert_eq!(env.bundle_comment().await, json!(current_bundle()));
    let xmin = format!(
        "SELECT xmin::text FROM pg_proc WHERE oid = '{s}.oxid_commit(text, text, text, boolean, jsonb)'::regprocedure"
    );
    let installed = env.scalar(&xmin).await;
    a.migrate(false).await.unwrap();
    assert_eq!(env.scalar(&xmin).await, installed, "installed again");
    env.drop().await;
}

/// A login granted oxid's tables but not owning them (before setup-roles) cannot install the
/// newer functions: it is told who can, and works once they have.
#[tokio::test]
async fn test_non_owner_is_told_to_ask_the_owner_to_migrate() {
    let Some(env) = Env::new().await else { return };
    let (s, role) = (env.schema.clone(), env.role("dml"));
    env.roles.lock().unwrap().push(role.clone());
    env.exec(&format!(
        "CREATE ROLE {role} LOGIN PASSWORD '{}';
         GRANT USAGE ON SCHEMA {s} TO {role};
         GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {s} TO {role};
         GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA {s} TO {role};
         COMMENT ON FUNCTION {s}.oxid_commit(text, text, text, boolean, jsonb) IS NULL;",
        pw()
    ))
    .await;
    let w = env.login(&role).await;
    let e = w.backend.initialize().await.unwrap_err();
    assert_eq!(
        oxid::agent::codes::resolve(&e),
        "migration_required",
        "{e:#}"
    );
    env.admin.migrate(false).await.unwrap();
    w.backend.initialize().await.unwrap();
    w.backend.create_workspace("w").await.unwrap();
    env.drop().await;
}

/// The bodies installed again after setup-roles: a database migrated by 0.11.1 and enforced
/// (setup-roles, a scoped writer) is migrated by the owner with this oxid. Every function stays
/// SECURITY DEFINER where it was (helpers never), with its grants and search_path, and the
/// writer writes with 0.11.1's calls and the new overloads; the query role still reads.
#[tokio::test]
async fn test_function_reinstall_after_setup_roles_keeps_enforcement() {
    let Some(env) = Env::new().await else { return };
    let s = env.schema.clone();
    env.exec(&format!(
        "DROP FUNCTION {s}.oxid_set_outputs(text, text, text, boolean, jsonb, bigint);
         DROP FUNCTION {s}.oxid_reseal(text, text, jsonb);"
    ))
    .await;
    env.exec(&include_str!("fixtures/postgres_functions_0_11_1.sql").replace("@S@", &s))
        .await;
    env.exec(&format!(
        "COMMENT ON FUNCTION {s}.oxid_commit(text, text, text, boolean, jsonb) IS NULL"
    ))
    .await;
    let ws = env.admin.create_workspace("prod").await.unwrap();
    let w = env.writer("w", whole("prod")).await;
    env.admin.setup_query_role(None).await.unwrap();

    // The owner (a member of the owner role) migrates with this oxid.
    env.admin.migrate(false).await.unwrap();
    assert_eq!(env.bundle_comment().await, json!(current_bundle()));
    let writers = writers_role_name(&env.database, &s);
    let functions = sqlx::query_as::<_, (String, bool, Option<Vec<String>>, bool, bool, bool)>(
        r"SELECT p.oid::regprocedure::text, p.prosecdef, p.proconfig,
                has_function_privilege($2, p.oid, 'EXECUTE'),
                EXISTS (SELECT 1 FROM aclexplode(p.proacl) a WHERE a.grantee = 0),
                p.proname LIKE 'oxid\_\_%'
         FROM pg_proc p WHERE p.pronamespace = $1::regnamespace AND p.proname LIKE 'oxid\_%'",
    )
    .bind(&s)
    .bind(&writers)
    .fetch_all(&env.pool)
    .await
    .unwrap();
    assert!(functions.len() > 20, "{functions:?}");
    for (f, definer, config, writers_execute, public, helper) in functions {
        assert_eq!(definer, !helper, "{f}: SECURITY DEFINER");
        assert_eq!(writers_execute, !helper, "{f}: EXECUTE for the writers");
        assert!(!public, "{f}: granted to PUBLIC");
        assert_eq!(
            config,
            Some(vec!["search_path=pg_catalog, pg_temp".to_string()]),
            "{f}"
        );
    }

    // The writer, with 0.11.1's calls (commit, the 5-argument outputs) and the new overloads.
    let h = process_holder();
    let run = w.backend.start_run(&ws, "apply", 1, &prov()).await.unwrap();
    w.backend
        .acquire_locks(&ws, &[WORKSPACE_LOCK_ADDRESS.into()], h, 300)
        .await
        .unwrap();
    let r = row(&ws, "terraform_data.a");
    w.backend
        .commit_change(
            &ChangeCommit {
                workspace_id: &ws,
                address: "terraform_data.a",
                run_id: Some(&run),
                write: RowWrite::Upsert(&r, None),
                history_action: "create",
                history_attributes: None,
                clears: JournalClear::Nothing,
                journal: None,
            },
            h,
        )
        .await
        .unwrap();
    w.backend
        .set_output(&ws, "", "o", "\"1\"", false, h)
        .await
        .unwrap();
    let serial = w.backend.workspace_serial(&ws).await.unwrap();
    let out = vec![(
        "o".to_string(),
        "\"2\"".to_string(),
        false,
        "\"string\"".to_string(),
    )];
    assert!(w
        .backend
        .set_outputs_if_serial(&ws, &out, h, serial)
        .await
        .unwrap());
    // The fenced reseal runs (as the owner) and refuses a scoped login, as the old one does.
    let reseal = |n: usize| match n {
        2 => format!("SELECT {}('{ws}', '[]'::jsonb)", env.f("oxid_reseal")),
        _ => format!(
            "SELECT {}('{ws}', '{h}', '[]'::jsonb)",
            env.f("oxid_reseal")
        ),
    };
    assert_eq!(sql(&w.pool, &reseal(2)).await, "OXW01");
    assert_eq!(sql(&w.pool, &reseal(3)).await, "OXW01");
    w.backend
        .complete_run(&run, "succeeded", 1, 0, None, None)
        .await
        .unwrap();

    // The query role still reads the state.
    let (_, rows) = env
        .admin
        .query_with_columns("SELECT address FROM resources")
        .await
        .unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
    env.drop().await;
}

// ─── The functions' checks ───

/// #55: a whole-workspace writer can no longer reset versions and the serial (`fresh`), swap a
/// workspace's lineage, or set a serial that breaks every later write; an import into an empty
/// workspace still adopts the state's lineage.
#[tokio::test]
async fn test_adopt_lineage_refuses_scoped_resets() {
    let Some(env) = Env::new().await else { return };
    let ws = env.admin.create_workspace("prod").await.unwrap();
    for a in ["terraform_data.a", "terraform_data.b"] {
        env.admin.upsert(&row(&ws, a)).await.unwrap();
    }
    let w = env.writer("w", whole("prod*")).await;
    let run = w
        .backend
        .start_run(&ws, "import", 0, &prov())
        .await
        .unwrap();
    w.backend
        .acquire_locks(&ws, &[WORKSPACE_LOCK_ADDRESS.into()], process_holder(), 300)
        .await
        .unwrap();
    let state = format!(
        "SELECT jsonb_build_array((SELECT serial FROM workspaces WHERE id = '{ws}'),
             (SELECT jsonb_agg(version ORDER BY address) FROM resources WHERE workspace_id = '{ws}'))"
    );
    let before = env.scalar(&state).await;
    let adopt = |lineage: &str, serial: &str, fresh: bool| {
        format!(
            "SELECT {}('{ws}', '{run}', '{}', {lineage}, {serial}, {fresh})",
            env.f("oxid_adopt_lineage"),
            process_holder()
        )
    };
    // `fresh` on a workspace with rows: ignored (versions and serial as they were).
    assert_eq!(sql(&w.pool, &adopt("NULL", "0", true)).await, "ok");
    assert_eq!(env.scalar(&state).await, before);
    assert_eq!(
        sql(&w.pool, &adopt("'another-lineage'", "0", false)).await,
        "OXW01"
    );
    assert_eq!(
        sql(&w.pool, &adopt("NULL", "9223372036854775807", false)).await,
        "OXW04"
    );
    assert_eq!(sql(&w.pool, &adopt("NULL", "-1", false)).await, "OXW04");
    assert_eq!(env.scalar(&state).await, before);

    // An import into an empty workspace takes the state's lineage and serial.
    let empty = env.admin.create_workspace("prod2").await.unwrap();
    w.backend
        .start_run(&empty, "import", 0, &prov())
        .await
        .unwrap();
    w.backend
        .acquire_locks(
            &empty,
            &[WORKSPACE_LOCK_ADDRESS.into()],
            process_holder(),
            300,
        )
        .await
        .unwrap();
    let tfstate = r#"{"version":4,"lineage":"imported-lineage","serial":7,"outputs":{},"resources":[{"mode":"managed","type":"terraform_data","name":"q",
        "provider":"provider[\"terraform.io/builtin/terraform\"]","instances":[{"attributes":{"id":"q1"}}]}]}"#;
    assert_eq!(
        w.backend
            .import_tfstate(&empty, tfstate, None, h())
            .await
            .unwrap()
            .imported,
        1
    );
    assert_eq!(
        env.scalar(&format!(
            "SELECT jsonb_build_array(lineage, serial >= 7) FROM workspaces WHERE id = '{empty}'"
        ))
        .await,
        json!(["imported-lineage", true])
    );
    env.drop().await;
}

/// #120: a crashed run stays crashed, whichever login finishes it.
#[tokio::test]
async fn test_finish_run_refuses_a_run_that_is_not_running() {
    let Some(env) = Env::new().await else { return };
    let ws = env.admin.create_workspace("prod").await.unwrap();
    let w = env.writer("w", whole("prod")).await;
    let run = w.backend.start_run(&ws, "apply", 0, &prov()).await.unwrap();
    env.exec(&format!(
        "UPDATE runs SET status = 'crashed' WHERE id = '{run}'"
    ))
    .await;
    for b in [&w.backend, &env.admin] {
        b.complete_run(&run, "succeeded", 1, 0, None, None)
            .await
            .unwrap_err();
    }
    assert_eq!(
        env.scalar(&format!("SELECT status FROM runs WHERE id = '{run}'"))
            .await,
        json!("crashed")
    );
    env.drop().await;
}

/// #66: run times are the database's, however skewed the client's clock.
#[tokio::test]
async fn test_run_times_come_from_the_database_clock() {
    let Some(env) = Env::new().await else { return };
    let ws = env.admin.create_workspace("w").await.unwrap();
    std::env::set_var("OXID_TEST_CLOCK_OFFSET_SECS", "-3600");
    let run = env.admin.start_run(&ws, "apply", 0, &prov()).await;
    let plan = env.admin.record_plan_run(&ws, &prov(), 0).await;
    let (run, plan) = (run.unwrap(), plan.unwrap());
    let done = env
        .admin
        .complete_run(&run, "succeeded", 0, 0, None, None)
        .await;
    std::env::remove_var("OXID_TEST_CLOCK_OFFSET_SECS");
    done.unwrap();
    for id in [&run, &plan] {
        let skew = env
            .scalar(&format!(
                "SELECT jsonb_build_array(abs(extract(epoch FROM now() - started_at)) < 60,
                     abs(extract(epoch FROM now() - completed_at)) < 60, status)
                 FROM runs WHERE id = '{id}'"
            ))
            .await;
        assert_eq!(skew, json!([true, true, "succeeded"]), "run {id}");
    }
    env.drop().await;
}

/// #113: a scoped writer begins only running runs (the backend records a saved plan's run
/// through one), reports results only for addresses in its scopes, cannot log a row change as
/// `no-op`, and cannot borrow another login's run for a row's revision.
#[tokio::test]
async fn test_scoped_runs_history_and_results_follow_what_was_written() {
    let Some(env) = Env::new().await else { return };
    let ws = env.admin.create_workspace("prod").await.unwrap();
    let (a, b) = (
        "module.team_a.terraform_data.x",
        "module.team_b.terraform_data.y",
    );
    for addr in [a, b] {
        env.admin.upsert(&row(&ws, addr)).await.unwrap();
    }
    let module = |m: &str| ScopeSpec {
        workspace: Some("prod".into()),
        module: Some(m.into()),
        ..Default::default()
    };
    let w_a = env.writer("w_a", module("module.team_a")).await;
    let w_b = env.writer("w_b", module("module.team_b")).await;
    let finished = json!({"id": uuid::Uuid::new_v4().to_string(), "status": "succeeded",
                          "operation": "apply", "holder": process_holder()});
    let begin = format!(
        "SELECT {}('{ws}', {})",
        env.f("oxid_begin_run"),
        lit(&finished)
    );
    assert_eq!(sql(&w_a.pool, &begin).await, "OXW04");
    let plan = w_a.backend.record_plan_run(&ws, &prov(), 2).await.unwrap();
    assert_eq!(
        env.scalar(&format!("SELECT status FROM runs WHERE id = '{plan}'"))
            .await,
        json!("succeeded")
    );

    let run = w_a
        .backend
        .start_run(&ws, "apply", 1, &prov())
        .await
        .unwrap();
    let results = |rows: Value| {
        format!(
            "SELECT {}('{run}', {})",
            env.f("oxid_run_results"),
            lit(&rows)
        )
    };
    let result =
        |addr: &str| json!({"resource_address": addr, "action": "update", "status": "succeeded"});
    assert_eq!(sql(&w_a.pool, &results(json!([result(b)]))).await, "OXW01");
    assert_eq!(sql(&w_a.pool, &results(result(a))).await, "OXW04");
    assert_eq!(sql(&w_a.pool, &results(json!([result(a)]))).await, "ok");

    // A changed row logged as `no-op` is logged as the update it is.
    w_a.backend
        .acquire_locks(&ws, &[a.to_string()], process_holder(), 300)
        .await
        .unwrap();
    let stored = env.admin.get_resource(&ws, a).await.unwrap().unwrap();
    let mut changed = stored.clone();
    changed.attributes_json = json!({"id": a, "size": 2}).to_string();
    let change = |r: &ResourceState, version| {
        let r = r.clone();
        let ws = ws.clone();
        let run = run.clone();
        let backend = &w_a.backend;
        async move {
            backend
                .commit_change(
                    &ChangeCommit {
                        workspace_id: &ws,
                        address: a,
                        run_id: Some(&run),
                        write: RowWrite::Upsert(&r, Some(version)),
                        history_action: "no-op",
                        history_attributes: Some(r#"{"benign":true}"#),
                        clears: JournalClear::Nothing,
                        journal: None,
                    },
                    process_holder(),
                )
                .await
        }
    };
    let version = change(&changed, stored.version).await.unwrap().unwrap();
    assert_eq!(
        env.scalar(&format!(
            "SELECT action FROM resource_history WHERE workspace_id = '{ws}' AND address = '{a}'
             ORDER BY captured_at DESC LIMIT 1"
        ))
        .await,
        json!("update")
    );
    // A sealed value is new ciphertext on every write (a random nonce): a no-op stays one.
    let mut sealed = changed.clone();
    sealed.attributes_json = json!({"id": a, "size": "oxenc:1:k1:AAAA"}).to_string();
    let version = change(&sealed, version).await.unwrap().unwrap();
    let mut resealed = sealed.clone();
    resealed.attributes_json = json!({"id": a, "size": "oxenc:1:k1:BBBB"}).to_string();
    let version = change(&resealed, version).await.unwrap().unwrap();
    assert_eq!(
        env.scalar(&format!(
            "SELECT action FROM resource_history WHERE workspace_id = '{ws}' AND address = '{a}'
             ORDER BY captured_at DESC LIMIT 1"
        ))
        .await,
        json!("no-op")
    );
    // Another login's run, which recorded commit c1, is no revision for this login's row.
    let mut theirs = prov();
    theirs.revision.commit = Some("c1".into());
    let run_b = w_b
        .backend
        .start_run(&ws, "apply", 0, &theirs)
        .await
        .unwrap();
    let mut borrowed = changed.clone();
    borrowed.revision.commit = Some("c1".into());
    borrowed.revision.run_id = Some(run_b);
    let e = change(&borrowed, version).await.unwrap_err();
    assert!(format!("{e:#}").contains("revision"), "{e:#}");
    env.drop().await;
}

/// #174: a scoped writer's locks always end, within an hour.
#[tokio::test]
async fn test_scoped_locks_need_a_bounded_ttl() {
    let Some(env) = Env::new().await else { return };
    let ws = env.admin.create_workspace("prod").await.unwrap();
    let w = env.writer("w", whole("prod")).await;
    let lock = |ttl: &str| {
        format!(
            "SELECT * FROM {}('{ws}', ARRAY['terraform_data.a'], 'h', 'run', {ttl}, NULL)",
            env.f("oxid_lock")
        )
    };
    assert_eq!(sql(&w.pool, &lock("NULL")).await, "OXW04");
    assert_eq!(sql(&w.pool, &lock("1e9")).await, "OXW04");
    assert_eq!(sql(&w.pool, &lock("300")).await, "ok");
    let ids = env
        .scalar(&format!(
            "SELECT array_agg(lock_id) FROM resource_locks WHERE workspace_id = '{ws}'"
        ))
        .await;
    let renew = |ttl: &str| {
        format!(
            "SELECT {}(ARRAY[{}], {ttl})",
            env.f("oxid_renew"),
            ids.as_array()
                .unwrap()
                .iter()
                .map(|i| format!("'{}'", i.as_str().unwrap()))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    assert_eq!(sql(&w.pool, &renew("1e9")).await, "OXW04");
    assert_eq!(sql(&w.pool, &renew("300")).await, "ok");
    // An unscoped login (an administrator's `state lock`) may still take one with no expiry.
    let admin_lock = format!(
        "SELECT * FROM {}('{ws}', ARRAY['terraform_data.b'], 'h2', 'run', NULL, NULL)",
        env.f("oxid_lock")
    );
    assert_eq!(sql(&env.pool, &admin_lock).await, "ok");
    env.drop().await;
}

/// #95: a run whose locks expired (its process died on another host) is marked crashed by the
/// next acquisition; one whose holder still holds a live lock stays running.
#[tokio::test]
async fn test_expired_locks_mark_their_runs_crashed_postgres() {
    let Some(env) = Env::new().await else { return };
    expired_locks_mark_runs_crashed(&env.admin).await;
    env.drop().await;
}

#[tokio::test]
async fn test_expired_locks_mark_their_runs_crashed_sqlite() {
    let b = oxid::state::sqlite::SqliteBackend::open_memory().unwrap();
    b.initialize().await.unwrap();
    expired_locks_mark_runs_crashed(&b).await;
}

async fn expired_locks_mark_runs_crashed(b: &dyn StateBackend) {
    let ws = b.create_workspace("w").await.unwrap();
    let holder = |n: &str| RunProvenance {
        holder: format!("ci@runner-{n} pid=1 host=elsewhere-{n} id=0000000{n}"),
        ..Default::default()
    };
    let (dead, alive) = (holder("1"), holder("2"));
    let dead_run = b.start_run(&ws, "apply", 1, &dead).await.unwrap();
    let alive_run = b.start_run(&ws, "apply", 1, &alive).await.unwrap();
    b.acquire_locks(&ws, &["terraform_data.a".into()], &dead.holder, 1)
        .await
        .unwrap();
    b.acquire_locks(&ws, &["terraform_data.b".into()], &alive.holder, 1)
        .await
        .unwrap();
    b.acquire_locks(&ws, &["terraform_data.c".into()], &alive.holder, 600)
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    b.acquire_locks(&ws, &["terraform_data.d".into()], process_holder(), 60)
        .await
        .unwrap();
    let status = |runs: &[oxid::state::models::RunRecord], id: &str| {
        runs.iter().find(|r| r.id == id).unwrap().status.clone()
    };
    let runs = b.list_runs(&ws, 10).await.unwrap();
    assert_eq!(status(&runs, &dead_run), "crashed");
    assert_eq!(status(&runs, &alive_run), "running");
    // Marked as a lost lease (it may still have been running), not as a death seen on its host.
    let dead = runs.iter().find(|r| r.id == dead_run).unwrap();
    assert_eq!(dead.error_code.as_deref(), Some("lease_expired"));
    assert!(dead
        .error_message
        .as_deref()
        .is_some_and(|m| m.contains("expired")));
    let alive = runs.iter().find(|r| r.id == alive_run).unwrap();
    assert_eq!(alive.error_code, None);
    // `state unlock --run` (or the holder seen dead on its host) settles it: gone, not in flight.
    b.release_holder(&ws, &dead.holder.clone().unwrap())
        .await
        .unwrap();
    let after = b
        .get_runs(&ws, std::slice::from_ref(&dead_run))
        .await
        .unwrap();
    assert_eq!(
        (after[0].status.as_str(), after[0].error_code.as_deref()),
        ("crashed", Some("unlocked"))
    );
}

/// A crashed run whose lease expired, its holder holding no lock any more: release_holder
/// settles it as unlocked, for an unscoped login and for the scoped login that owns it (and
/// leaves another login's run as it was).
#[tokio::test]
async fn test_release_holder_without_locks_settles_lease_expired() {
    let Some(env) = Env::new().await else { return };
    let ws = env.admin.create_workspace("prod").await.unwrap();
    let w = env.writer("w", whole("prod")).await;
    let holder = |n: &str| RunProvenance {
        holder: format!("ci@runner-{n} pid=1 host=elsewhere-{n} id=0000000{n}"),
        ..Default::default()
    };
    let lost = |id: &str| {
        format!(
            "UPDATE runs SET status = 'crashed', error_code = 'lease_expired' WHERE id = '{id}'"
        )
    };
    let pool = &env.pool;
    let code = |id: String| async move {
        scalar(
            pool,
            &format!("SELECT error_code FROM runs WHERE id = '{id}'"),
        )
        .await
    };
    let (mine, admins, theirs) = (holder("1"), holder("2"), holder("3"));
    let my_run = w.backend.start_run(&ws, "apply", 0, &mine).await.unwrap();
    let admin_run = env.admin.start_run(&ws, "apply", 0, &admins).await.unwrap();
    let their_run = env.admin.start_run(&ws, "apply", 0, &theirs).await.unwrap();
    for id in [&my_run, &admin_run, &their_run] {
        env.exec(&lost(id)).await;
    }
    assert_eq!(
        w.backend.release_holder(&ws, &mine.holder).await.unwrap(),
        0
    );
    assert_eq!(
        w.backend.release_holder(&ws, &theirs.holder).await.unwrap(),
        0
    );
    assert_eq!(
        env.admin.release_holder(&ws, &admins.holder).await.unwrap(),
        0
    );
    assert_eq!(code(my_run).await, json!("unlocked"));
    assert_eq!(code(admin_run).await, json!("unlocked"));
    assert_eq!(code(their_run).await, json!("lease_expired"));
    env.drop().await;
}

/// #57: root outputs are stored only while the workspace's serial is the one read before the
/// rows they were evaluated from.
#[tokio::test]
async fn test_outputs_compare_and_set_postgres() {
    let Some(env) = Env::new().await else { return };
    outputs_compare_and_set(&env.admin).await;
    env.drop().await;
}

#[tokio::test]
async fn test_outputs_compare_and_set_sqlite() {
    let b = oxid::state::sqlite::SqliteBackend::open_memory().unwrap();
    b.initialize().await.unwrap();
    outputs_compare_and_set(&b).await;
}

async fn outputs_compare_and_set(b: &dyn StateBackend) {
    let ws = b.create_workspace("w").await.unwrap();
    b.lock_all(&ws).await;
    let out = |v: &str| {
        vec![(
            "o".to_string(),
            v.to_string(),
            false,
            "\"string\"".to_string(),
        )]
    };
    let serial = b.workspace_serial(&ws).await.unwrap();
    // Another run writes a row after the evaluation read the rows.
    b.upsert(&row(&ws, "terraform_data.a")).await.unwrap();
    assert!(!b
        .set_outputs_if_serial(&ws, &out("\"stale\""), h(), serial)
        .await
        .unwrap());
    assert!(b.get_output(&ws, "", "o").await.unwrap().is_none());
    let serial = b.workspace_serial(&ws).await.unwrap();
    assert!(b
        .set_outputs_if_serial(&ws, &out("\"fresh\""), h(), serial)
        .await
        .unwrap());
    let o = b.get_output(&ws, "", "o").await.unwrap().unwrap();
    assert_eq!(
        (o.output_value.as_str(), o.output_type.as_deref()),
        ("\"fresh\"", Some("\"string\""))
    );
}

/// `get_runs`: the runs with those ids in every status, refused and plan runs too, with their
/// error codes; nothing for no ids or another workspace's.
#[tokio::test]
async fn test_get_runs_postgres() {
    let Some(env) = Env::new().await else { return };
    get_runs(&env.admin).await;
    // A scoped writer reads them as list_runs does.
    let w = env.writer("w", whole("*")).await;
    get_runs(&w.backend).await;
    env.drop().await;
}

#[tokio::test]
async fn test_get_runs_sqlite() {
    let b = oxid::state::sqlite::SqliteBackend::open_memory().unwrap();
    b.initialize().await.unwrap();
    get_runs(&b).await;
}

async fn get_runs(b: &dyn StateBackend) {
    let name = uuid::Uuid::new_v4().simple().to_string();
    let ws = b.create_workspace(&name).await.unwrap();
    let other = b.create_workspace(&format!("{name}x")).await.unwrap();
    let running = b.start_run(&ws, "apply", 0, &prov()).await.unwrap();
    let refused = b
        .record_refused_run(&ws, "apply", &prov(), "lock_held", "held")
        .await
        .unwrap();
    let plan = b.record_plan_run(&ws, &prov(), 1).await.unwrap();
    let elsewhere = b.start_run(&other, "apply", 0, &prov()).await.unwrap();
    assert!(b.get_runs(&ws, &[]).await.unwrap().is_empty());
    let ids = [&running, &refused, &plan, &elsewhere].map(|s| s.to_string());
    let mut got: Vec<_> = (b.get_runs(&ws, &ids).await.unwrap().into_iter())
        .map(|r| (r.id, r.status, r.error_code))
        .collect();
    got.sort();
    let mut want = vec![
        (running, "running".to_string(), None),
        (
            refused,
            "refused".to_string(),
            Some("lock_held".to_string()),
        ),
        (plan, "succeeded".to_string(), None),
    ];
    want.sort();
    assert_eq!(got, want);
}

/// A run born finished (refused, plan -out) is begun and completed in one transaction: a
/// failure between the two leaves no running row behind.
#[tokio::test]
async fn test_born_finished_run_is_atomic() {
    let Some(env) = Env::new().await else { return };
    let ws = env.admin.create_workspace("w").await.unwrap();
    std::env::set_var("OXID_TEST_FAULT", "fail-after-begin-run:run");
    let refused = env
        .admin
        .record_refused_run(&ws, "apply", &prov(), "lock_held", "held")
        .await;
    std::env::remove_var("OXID_TEST_FAULT");
    refused.unwrap_err();
    assert_eq!(
        env.scalar(&format!(
            "SELECT count(*) FROM runs WHERE workspace_id = '{ws}'"
        ))
        .await,
        json!(0)
    );
    env.drop().await;
}

// ─── Connections and migrations ───

/// #133: a role whose default isolation is SERIALIZABLE still writes.
#[tokio::test]
async fn test_writes_work_for_a_serializable_default_role() {
    let Some(env) = Env::new().await else { return };
    let role = env.role("ser");
    env.roles.lock().unwrap().push(role.clone());
    let me: String = sqlx::query_scalar("SELECT current_user::text")
        .fetch_one(&env.pool)
        .await
        .unwrap();
    env.exec(&format!(
        "CREATE ROLE {role} LOGIN PASSWORD '{}';
         GRANT \"{me}\" TO {role};
         ALTER ROLE {role} SET default_transaction_isolation = 'serializable';",
        pw()
    ))
    .await;
    let w = env.login(&role).await;
    let ws = w.backend.create_workspace("ser").await.unwrap();
    w.backend
        .upsert(&row(&ws, "terraform_data.a"))
        .await
        .unwrap();
    env.drop().await;
}

/// #134: two first `init`s at once both succeed, with the same workspace.
#[tokio::test]
async fn test_concurrent_create_workspace_is_idempotent() {
    let Some(env) = Env::new().await else { return };
    let other = PostgresBackend::connect(&env.url, &env.schema)
        .await
        .unwrap();
    for i in 0..10 {
        let name = format!("ws{i}");
        let (a, b) = tokio::join!(
            env.admin.create_workspace(&name),
            other.create_workspace(&name)
        );
        assert_eq!(a.unwrap(), b.unwrap(), "{name}");
    }
    env.drop().await;
}

/// #92: a connection whose search_path is not oxid's schema (a pooler dropped the `options`
/// startup parameter) is refused before any read or write.
#[tokio::test]
async fn test_connection_on_another_schema_is_refused() {
    let Some(env) = Env::new().await else { return };
    std::env::set_var("OXID_TEST_DROP_PG_OPTIONS", "1");
    let connected = PostgresBackend::connect(&env.url, &env.schema).await;
    std::env::remove_var("OXID_TEST_DROP_PG_OPTIONS");
    let e = connected.err().expect("connected on another schema");
    assert!(format!("{e:#}").contains("search_path"), "{e:#}");
    env.drop().await;
}

/// #93: a migration that waits for another session's lock gives up within the lock timeout,
/// naming the session, and leaves no partial migration.
#[tokio::test]
async fn test_migration_lock_timeout_names_the_blocker() {
    let Some(env) = Env::new().await else { return };
    env.exec("DELETE FROM schema_migrations WHERE version = 11")
        .await;
    let mut blocker = env.pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM resources LIMIT 1")
        .execute(&mut *blocker)
        .await
        .unwrap();
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocker)
        .await
        .unwrap();
    let b = PostgresBackend::connect(&env.url, &env.schema)
        .await
        .unwrap();
    let started = std::time::Instant::now();
    let e = b.migrate(false).await.unwrap_err();
    assert!(started.elapsed() < std::time::Duration::from_secs(30));
    let text = format!("{e:#}");
    assert!(
        text.contains("waited more than 10s") && text.contains(&format!("pid {pid}")),
        "{text}"
    );
    blocker.rollback().await.unwrap();
    assert_eq!(
        env.scalar("SELECT count(*) FROM schema_migrations WHERE version = 11")
            .await,
        json!(0)
    );
    b.migrate(false).await.unwrap();
    assert_eq!(
        env.scalar("SELECT count(*) FROM schema_migrations WHERE version = 11")
            .await,
        json!(1)
    );
    env.drop().await;
}

/// #119: an error that is not the server's after a write's COMMIT leaves its outcome unknown
/// (no one-at-a-time replay that would write its history again).
#[tokio::test]
async fn test_lost_commit_reply_is_outcome_unknown() {
    let Some(env) = Env::new().await else { return };
    let ws = env.admin.create_workspace("w").await.unwrap();
    env.admin.lock_all(&ws).await;
    let r = row(&ws, "terraform_data.a");
    let write = BatchWrite::Change(ChangeCommit {
        workspace_id: &ws,
        address: "terraform_data.a",
        run_id: None,
        write: RowWrite::Upsert(&r, None),
        history_action: "create",
        history_attributes: None,
        clears: JournalClear::Nothing,
        journal: None,
    });
    std::env::set_var("OXID_TEST_FAULT", "lose-commit-reply:batch");
    let saved = env.admin.commit_batch(&[write], h()).await;
    std::env::remove_var("OXID_TEST_FAULT");
    let e = saved.unwrap_err();
    assert!(e.downcast_ref::<CommitUnknown>().is_some(), "{e:#}");
    assert!(env
        .admin
        .get_resource(&ws, "terraform_data.a")
        .await
        .unwrap()
        .is_some());
    env.drop().await;
}

/// #56: a re-encryption whose lease expired between reading a batch and writing it (a machine
/// asleep) is refused, and the row another run wrote meanwhile stays as written.
#[test]
fn test_reseal_after_a_lost_lease_is_refused() {
    let Some(url) = common::pg_url() else { return };
    // The child inherits this process's environment, which the other tests change.
    let _serial = SERIAL.blocking_lock();
    let db = project::Db::Pg {
        url,
        schema: format!(
            "h112_a_pg_r{}",
            &uuid::Uuid::new_v4().simple().to_string()[..10]
        ),
    };
    let config = r#"
variable "pw" {
  type      = string
  sensitive = true
}
resource "terraform_data" "a" {
  input = var.pw
}
"#;
    let mut p = project::Project::new(&db, config);
    p.set_env("TF_VAR_pw", "secret-one");
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p.set_env("OXID_STATE_PASSPHRASE", "correct-horse-battery-staple-1");
    p.set_env("OXID_TEST_PBKDF2_ROUNDS", "1000");
    let child = p
        .cmd(
            &["state", "encryption", "enable", "-auto-approve"],
            &[
                ("OXID_TEST_LOCK_TTL_SECS", "2"),
                ("OXID_TEST_BATCH_SECS", "8"),
                ("OXID_TEST_FAULT", "pause-before-reseal:resources"),
            ],
        )
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    // The lease ends while the batch is held; another run then writes the row.
    std::thread::sleep(std::time::Duration::from_secs(5));
    p.exec(
        "UPDATE resources SET attributes_json = '{\"input\": \"two\"}', version = version + 1
         WHERE address = 'terraform_data.a'",
    );
    let o = child.wait_with_output().unwrap();
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(!o.status.success(), "the reseal went through: {err}");
    let attrs =
        p.query("SELECT attributes_json::text FROM resources WHERE address = 'terraform_data.a'");
    assert_eq!(
        attrs,
        vec![Some("{\"input\": \"two\"}".to_string())],
        "{err}"
    );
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
