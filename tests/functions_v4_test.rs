//! Design 0010 (4.5, 5.1, 5.3, 5.5, 10.5, 12.4), owned by track S2: PostgreSQL write functions
//! version 4. Every version 3 signature kept; the migration record's compare and set and its
//! edges; the commit guard; older clients' sightings; plan keys; `oxid_delete_workspace_v4`;
//! the grants before and after `setup-roles`; lock reclaim; and, with `OXID_PREV_BIN` (the
//! released 0.11.3), 0.11.3 on a version 4 database. PostgreSQL only: skipped without
//! `OXID_TEST_PG_URL`, which must log in as a superuser (roles are made and dropped per test).

#![cfg(feature = "postgres")]

mod common;
#[path = "common/project.rs"]
mod project;

use oxid::migration::record::{allowed, MigrationState};
use oxid::state::backend::StateBackend;
use oxid::state::lock::process_holder;
use oxid::state::models::{
    ChangeCommit, JournalClear, MigrationRecordRow, ResourceState, RowWrite, RunProvenance,
};
use oxid::state::postgres::roles::ScopeSpec;
use oxid::state::postgres::PostgresBackend;
use serde_json::{json, Value};
use sqlx::PgPool;
use std::process::Command;

/// One test at a time: role DDL of concurrent tests can collide ("tuple concurrently updated").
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

async fn pool(url: &str) -> PgPool {
    sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(url)
        .await
        .unwrap()
}

/// `q`: "ok", or its SQLSTATE and message.
async fn sql(pool: &PgPool, q: &str) -> String {
    match sqlx::raw_sql(q).execute(pool).await {
        Ok(_) => "ok".into(),
        Err(e) => match e.as_database_error() {
            Some(d) => format!("{} {}", d.code().unwrap_or_default(), d.message()),
            None => e.to_string(),
        },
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

fn lit(v: &Value) -> String {
    format!("'{}'::jsonb", v.to_string().replace('\'', "''"))
}

fn code(e: &anyhow::Error) -> &'static str {
    oxid::agent::codes::resolve(e)
}

/// A schema with oxid's tables (functions version 4), its superuser pool and the roles made.
struct Env {
    _serial: tokio::sync::MutexGuard<'static, ()>,
    url: String,
    schema: String,
    tag: String,
    admin: PostgresBackend,
    su: PgPool,
    roles: std::sync::Mutex<Vec<String>>,
}

impl Env {
    async fn new() -> Option<Env> {
        let url = common::pg_url()?;
        let serial = SERIAL.lock().await;
        let tag = format!("f{}", &uuid::Uuid::new_v4().simple().to_string()[..10]);
        let schema = format!("oxid_{tag}");
        let admin = PostgresBackend::connect(&url, &schema).await.unwrap();
        admin.initialize().await.unwrap();
        let su = pool(&with_path(&url, &schema)).await;
        Some(Env {
            _serial: serial,
            url,
            schema,
            tag,
            admin,
            su,
            roles: Default::default(),
        })
    }

    fn f(&self, name: &str) -> String {
        format!("{}.{name}", self.schema)
    }

    async fn exec(&self, q: &str) {
        assert_eq!(sql(&self.su, q).await, "ok", "{q}");
    }

    /// A login role `name` (with a password); `grants` run for it (`{r}` is its name).
    async fn login(&self, name: &str, grants: &str) -> (String, String) {
        let role = format!("{}_{name}", self.tag);
        self.roles.lock().unwrap().push(role.clone());
        self.exec(&format!("CREATE ROLE {role} LOGIN PASSWORD '{}'", pw()))
            .await;
        if !grants.is_empty() {
            self.exec(&grants.replace("{r}", &role)).await;
        }
        let url = url_as(&self.url, &role, &pw());
        (role, url)
    }

    /// Install the write functions again, as a 0.11.4 writer does on a version 3 database:
    /// the grants are copied from `resources` then.
    async fn reinstall(&self) {
        self.exec(&format!(
            "COMMENT ON FUNCTION {} IS 'oxid write functions 3'",
            self.f("oxid_commit(text, text, text, boolean, jsonb)")
        ))
        .await;
        self.admin.migrate(false).await.unwrap();
    }

    async fn workspace(&self, name: &str) -> String {
        self.admin.create_workspace(name).await.unwrap()
    }

    /// A running run of `holder` with `operation` in `ws`, through `p`.
    async fn run(&self, p: &PgPool, ws: &str, holder: &str, operation: &str) -> String {
        let id = uuid::Uuid::new_v4().to_string();
        let run = json!({"id": id, "status": "running", "operation": operation, "holder": holder});
        let q = format!("SELECT {}('{ws}', {})", self.f("oxid_begin_run"), lit(&run));
        assert_eq!(sql(p, &q).await, "ok", "{q}");
        id
    }

    async fn lock(&self, p: &PgPool, ws: &str, holder: &str, address: &str) {
        let q = format!(
            "SELECT {}('{ws}', ARRAY['{address}'], '{holder}', 'run', 300, NULL)",
            self.f("oxid_lock")
        );
        assert_eq!(sql(p, &q).await, "ok", "{q}");
    }

    /// `oxid_commit` of `ops` through `p` (no `oxid.client`: what 0.11.3 sends).
    async fn commit(
        &self,
        p: &PgPool,
        ws: &str,
        run: Option<&str>,
        holder: &str,
        ops: Value,
    ) -> String {
        let run = run.map_or("NULL".to_string(), |r| format!("'{r}'"));
        sql(
            p,
            &format!(
                "SELECT {}('{ws}', {run}, '{holder}', false, {})",
                self.f("oxid_commit"),
                lit(&ops)
            ),
        )
        .await
    }

    /// An active record in `state` whose move there is now (the database's clock).
    async fn record(&self, ws: &str, state: &str) -> String {
        let id = uuid::Uuid::new_v4().to_string();
        self.exec(&format!(
            "INSERT INTO migration_records (id, workspace_id, state, active, source_json,
                last_event_at, created_at, updated_at, state_changed_at)
             VALUES ('{id}', '{ws}', '{state}', {}, '{{}}', clock_timestamp(),
                clock_timestamp(), clock_timestamp(), clock_timestamp())",
            !matches!(state, "aborted" | "source_owned" | "retired")
        ))
        .await;
        id
    }

    async fn drop(self) {
        let p = PgPool::connect(&self.url).await.unwrap();
        for s in [format!("{}_redacted", self.schema), self.schema.clone()] {
            sqlx::query(&format!("DROP SCHEMA IF EXISTS {s} CASCADE"))
                .execute(&p)
                .await
                .unwrap();
        }
        let database: String = sqlx::query_scalar("SELECT current_database()::text")
            .fetch_one(&p)
            .await
            .unwrap();
        let mut roles = std::mem::take(&mut *self.roles.lock().unwrap());
        use oxid::state::postgres::roles::{
            owner_role_name, planners_role_name, writers_role_name,
        };
        roles.extend([
            planners_role_name(&database, &self.schema),
            writers_role_name(&database, &self.schema),
            owner_role_name(&database, &self.schema),
        ]);
        for role in roles {
            let exists: bool =
                sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)")
                    .bind(&role)
                    .fetch_one(&p)
                    .await
                    .unwrap();
            if exists {
                for q in [
                    format!("DROP OWNED BY {role} CASCADE"),
                    format!("DROP ROLE {role}"),
                ] {
                    sqlx::query(&q).execute(&p).await.unwrap();
                }
            }
        }
    }
}

/// One state write through `b` as a run of its own (a row upsert under its lock): what every
/// 0.11.4 apply does, with its `oxid.client`.
async fn backend_write(b: &PostgresBackend, ws: &str, address: &str) -> anyhow::Result<()> {
    let run = b.start_run(ws, "apply", 1, &prov()).await?;
    let locks = b
        .acquire_locks(ws, &[address.to_string()], process_holder(), 300)
        .await?;
    let mut r = ResourceState::new(
        ws,
        "terraform_data",
        address.rsplit('.').next().unwrap(),
        address,
    );
    r.status = "created".into();
    r.attributes_json = json!({"id": address}).to_string();
    let change = ChangeCommit {
        workspace_id: ws,
        address,
        run_id: Some(&run),
        write: RowWrite::Upsert(&r, None),
        history_action: "create",
        history_attributes: None,
        clears: JournalClear::Nothing,
        journal: None,
    };
    let done = b.commit_change(&change, process_holder()).await;
    let ids: Vec<String> = locks.iter().map(|l| l.lock_id.clone()).collect();
    b.release_locks(&ids).await?;
    b.complete_run(&run, "succeeded", 1, 0, None, None).await?;
    done.map(|_| ())
}

/// Whether this build's own `oxid.client` is 0.11.4 or later, which the functions do not note
/// (before the release's version bump it is not, and its writes are noted like 0.11.3's).
fn this_build_is_current() -> bool {
    let core = env!("CARGO_PKG_VERSION").split('-').next().unwrap();
    let v: Vec<u64> = core.split('.').map(|n| n.parse().unwrap()).collect();
    v >= vec![0, 11, 4]
}

fn prov() -> RunProvenance {
    RunProvenance {
        holder: process_holder().to_string(),
        ..Default::default()
    }
}

fn journal(ws: &str, run: &str, address: &str) -> Value {
    json!({"op": "journal_add", "journal": {"id": uuid::Uuid::new_v4().to_string(),
        "workspace_id": ws, "run_id": run, "address": address, "action": "create",
        "planned_json": null, "created_at": "2026-12-28T00:00:00Z"}})
}

fn record_row(id: &str, ws: &str, state: &str) -> MigrationRecordRow {
    MigrationRecordRow {
        id: id.to_string(),
        workspace_id: ws.to_string(),
        state: state.to_string(),
        active: !matches!(state, "aborted" | "source_owned" | "retired"),
        source_json: "{}".to_string(),
        attestation_json: None,
        verify_json: None,
        last_event_run_id: None,
        last_event_at: String::new(),
        created_at: String::new(),
        updated_at: String::new(),
        state_changed_at: String::new(),
        version: 0,
    }
}

const STATES: [&str; 12] = [
    "assessed",
    "snapshotted",
    "shadow_verified",
    "source_frozen",
    "final_sync",
    "cutover_verified",
    "oxid_owned",
    "source_written",
    "hand_back_pending",
    "source_owned",
    "aborted",
    "retired",
];

/// The edges of design 0010, 5.2 (a self edge is listed where the table lists one).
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

/// The version 3 signatures 0.11.3 installs (its `pg_proc`), which 0.11.3 calls.
const V3: &[&str] = &[
    "oxid__any_scope(text,boolean)",
    "oxid__change(text,text,boolean,jsonb)",
    "oxid__check_revision(text,text,resources)",
    "oxid__fence(text,text,text[],boolean)",
    "oxid__glob(text,text)",
    "oxid__guard()",
    "oxid__history(text,text,text,jsonb,text,text,boolean)",
    "oxid__in_scope(text,text,boolean)",
    "oxid__journal_add(text,text,boolean,jsonb)",
    "oxid__refuse_scope(text,text)",
    "oxid__run(text,text,text,boolean)",
    "oxid__scopes()",
    "oxid__stale(text,text,bigint)",
    "oxid__unscoped()",
    "oxid_address_parts(text)",
    "oxid_adopt_lineage(text,text,text,text,bigint,boolean)",
    "oxid_adopt_lineage(text,text,text,text,bigint,boolean,boolean)",
    "oxid_begin_run(text,jsonb)",
    "oxid_commit(text,text,text,boolean,jsonb)",
    "oxid_create_workspace(text,text,text)",
    "oxid_delete_workspace(text)",
    "oxid_finish_run(text,text,integer,integer,text,text,timestamp with time zone)",
    "oxid_force_unlock(text,text)",
    "oxid_lock(text,text[],text,text,double precision,text)",
    "oxid_register_provider(text,text,text,text)",
    "oxid_release_holder(text,text)",
    "oxid_renew(text[],double precision)",
    "oxid_reseal(text,jsonb)",
    "oxid_reseal(text,text,jsonb)",
    "oxid_run_results(text,jsonb)",
    "oxid_set_outputs(text,text,text,boolean,jsonb)",
    "oxid_set_outputs(text,text,text,boolean,jsonb,bigint)",
    "oxid_set_pin(text,text,text,boolean,text)",
    "oxid_set_pin(text,text,text,boolean,text,text)",
    "oxid_unlock(text[])",
];

/// Every version 3 signature stays (with its return type), version 4 adds functions only,
/// and the bundle records version 4.
#[tokio::test]
async fn v4_keeps_every_v3_signature() {
    let Some(env) = Env::new().await else { return };
    let listed = rows(
        &env.su,
        &format!(
            "SELECT p.oid::regprocedure::text AS sig, pg_get_function_result(p.oid) AS ret
             FROM pg_proc p WHERE p.pronamespace = '{}'::regnamespace",
            env.schema
        ),
    )
    .await;
    let sigs: Vec<&str> = listed.iter().map(|r| r["sig"].as_str().unwrap()).collect();
    for s in V3 {
        assert!(sigs.contains(s), "{s} missing from {sigs:?}");
    }
    let new: Vec<&str> = sigs.iter().filter(|s| !V3.contains(s)).copied().collect();
    let mut expected = vec![
        "oxid__client_current(text)",
        "oxid__migration_edge(text,text)",
        "oxid__migration_guard(text,text,text)",
        "oxid__note_client(text)",
        "oxid_delete_workspace_v4(text)",
        "oxid_migration_record(text)",
        "oxid_older_client_seen(text,double precision)",
        "oxid_plan_key(text,boolean)",
        "oxid_put_migration_record(text,jsonb,bigint)",
    ];
    let mut new = new;
    new.sort();
    expected.sort();
    assert_eq!(new, expected);
    let comment = scalar(
        &env.su,
        &format!(
            "obj_description('{}'::regprocedure, 'pg_proc')",
            env.f("oxid_commit(text, text, text, boolean, jsonb)")
        ),
    )
    .await;
    assert_eq!(comment, json!("oxid write functions 4"));
    // Only the four state-writing bodies of version 3 call the new helpers.
    let v3 = include_str!("../src/state/postgres_functions.sql");
    assert_eq!(v3.matches("oxid__note_client(ws)").count(), 4);
    assert_eq!(v3.matches("oxid__migration_guard(ws").count(), 4);
    env.drop().await;
}

/// `oxid__migration_edge` is design 0010's table, and agrees with `allowed` once track M
/// fills it in.
#[tokio::test]
async fn edges_match_the_design_and_allowed() {
    let Some(env) = Env::new().await else { return };
    let got = rows(
        &env.su,
        &format!(
            "SELECT a.s AS src, b.s AS dst FROM unnest(ARRAY['{}']) a(s), unnest(ARRAY['{}']) b(s)
             WHERE {}(a.s, b.s)",
            STATES.join("','"),
            STATES.join("','"),
            env.f("oxid__migration_edge")
        ),
    )
    .await;
    let mut got: Vec<(String, String)> = got
        .iter()
        .map(|r| {
            (
                r["src"].as_str().unwrap().into(),
                r["dst"].as_str().unwrap().into(),
            )
        })
        .collect();
    let mut want: Vec<(String, String)> = EDGES
        .iter()
        .map(|(f, t)| (f.to_string(), t.to_string()))
        .collect();
    got.sort();
    want.sort();
    assert_eq!(got, want);
    let state = |s: &str| -> MigrationState { serde_json::from_value(json!(s)).unwrap() };
    let rust: Vec<(String, String)> = STATES
        .iter()
        .flat_map(|f| STATES.iter().map(move |t| (*f, *t)))
        .filter(|(f, t)| allowed(state(f), state(t)))
        .map(|(f, t)| (f.to_string(), t.to_string()))
        .collect();
    // shortcut: `allowed` is a stub allowing nothing until track M fills it in; from then on
    // the two must be equal (off the diagonal: a same-state put is always allowed).
    if !rust.is_empty() {
        let off = |v: &[(String, String)]| -> Vec<(String, String)> {
            let mut v: Vec<_> = v.iter().filter(|(f, t)| f != t).cloned().collect();
            v.sort();
            v
        };
        assert_eq!(
            off(&rust),
            off(&want),
            "allowed() and oxid__migration_edge differ"
        );
    }
    env.drop().await;
}

/// `oxid_put_migration_record` through the backend: insert `assessed` only, compare and set,
/// edges checked on the server, same-state puts keep `state_changed_at`, server clock.
#[tokio::test]
async fn put_record_compare_and_set() {
    let Some(env) = Env::new().await else { return };
    let ws = env.workspace("prod").await;
    let b = &env.admin;
    let err = b
        .put_migration_record(&record_row("m1", &ws, "snapshotted"), None)
        .await
        .unwrap_err();
    assert_eq!(code(&err), "migration_precondition", "{err:#}");
    assert_eq!(
        b.put_migration_record(&record_row("m1", &ws, "assessed"), None)
            .await
            .unwrap(),
        1
    );
    // A second active record (two `assess` at once): changed.
    let err = b
        .put_migration_record(&record_row("m2", &ws, "assessed"), None)
        .await
        .unwrap_err();
    assert_eq!(code(&err), "record_changed", "{err:#}");
    let r = b.migration_record(&ws).await.unwrap().unwrap();
    assert_eq!((r.id.as_str(), r.version), ("m1", 1));
    // A stale version: changed, with what was found.
    let err = b
        .put_migration_record(&record_row("m1", &ws, "snapshotted"), Some(7))
        .await
        .unwrap_err();
    assert_eq!(code(&err), "record_changed", "{err:#}");
    assert!(format!("{err:#}").contains("Some(1)"), "{err:#}");
    assert_eq!(
        b.put_migration_record(&record_row("m1", &ws, "snapshotted"), Some(1))
            .await
            .unwrap(),
        2
    );
    let moved = b.migration_record(&ws).await.unwrap().unwrap();
    assert!(moved.state_changed_at > r.state_changed_at);
    // A same-state put moves updated_at and last_event_at, not state_changed_at.
    let mut same = record_row("m1", &ws, "snapshotted");
    same.verify_json = Some(r#"{"result":"differs"}"#.into());
    assert_eq!(b.put_migration_record(&same, Some(2)).await.unwrap(), 3);
    let after = b.migration_record(&ws).await.unwrap().unwrap();
    assert_eq!(after.state_changed_at, moved.state_changed_at);
    assert!(after.updated_at > moved.updated_at && after.last_event_at > moved.last_event_at);
    assert_eq!(
        after.verify_json.as_deref(),
        Some(r#"{"result":"differs"}"#)
    );
    // A disallowed edge sent by hand is refused on the server (OXW12).
    let q = format!(
        "SELECT {}('{ws}', {}, 3)",
        env.f("oxid_put_migration_record"),
        lit(
            &json!({"id": "m1", "workspace_id": ws, "state": "oxid_owned", "active": true,
                    "source_json": {}})
        )
    );
    let refused = sql(&env.su, &q).await;
    assert!(refused.starts_with("OXW12"), "{refused}");
    let err = b
        .put_migration_record(&record_row("m1", &ws, "oxid_owned"), Some(3))
        .await
        .unwrap_err();
    assert_eq!(code(&err), "migration_precondition", "{err:#}");
    // `active` must be what the state says.
    let q = format!(
        "SELECT {}('{ws}', {}, 3)",
        env.f("oxid_put_migration_record"),
        lit(
            &json!({"id": "m1", "workspace_id": ws, "state": "aborted", "active": true,
                    "source_json": {}})
        )
    );
    assert!(sql(&env.su, &q).await.starts_with("OXW04"));
    // An ended record is no active record; a new migration starts.
    assert_eq!(
        b.put_migration_record(&record_row("m1", &ws, "aborted"), Some(3))
            .await
            .unwrap(),
        4
    );
    assert_eq!(b.migration_record(&ws).await.unwrap(), None);
    assert_eq!(
        b.put_migration_record(&record_row("m2", &ws, "assessed"), None)
            .await
            .unwrap(),
        1
    );
    env.drop().await;
}

/// The commit guard (design 0010, 5.3) on a direct `oxid_commit` from a 0.11.3-style caller:
/// a run that locked before the record moved finishes; one that locked after is refused at its
/// first `journal_add`; journal clears, syncs and exports pass; recovery passes in
/// `source_written` only; pins and adopt-lineage are refused too.
#[tokio::test]
async fn guard_refuses_writes_that_began_after_the_move() {
    let Some(env) = Env::new().await else { return };
    let ws = env.workspace("prod").await;
    let su = &env.su;
    let early = env.run(su, &ws, "early", "apply").await;
    env.lock(su, &ws, "early", "terraform_data.a").await;
    // No record: nothing refused.
    assert_eq!(
        env.commit(
            su,
            &ws,
            Some(&early),
            "early",
            json!([journal(&ws, &early, "terraform_data.a")])
        )
        .await,
        "ok"
    );
    let m = env.record(&ws, "hand_back_pending").await;
    let late = env.run(su, &ws, "late", "apply").await;
    env.lock(su, &ws, "late", "terraform_data.b").await;
    assert_eq!(
        env.commit(
            su,
            &ws,
            Some(&early),
            "early",
            json!([journal(&ws, &early, "terraform_data.a")])
        )
        .await,
        "ok"
    );
    let refused = env
        .commit(
            su,
            &ws,
            Some(&late),
            "late",
            json!([journal(&ws, &late, "terraform_data.b")]),
        )
        .await;
    assert!(
        refused.starts_with("OXW10")
            && refused.contains("hand_back_pending")
            && refused.contains(&m),
        "{refused}"
    );
    // The run resolved from the holder when none is given; none at all: refused.
    let refused = env
        .commit(
            su,
            &ws,
            None,
            "late",
            json!([journal(&ws, &late, "terraform_data.b")]),
        )
        .await;
    assert!(refused.starts_with("OXW10"), "{refused}");
    assert_eq!(
        env.commit(
            su,
            &ws,
            None,
            "early",
            json!([journal(&ws, &early, "terraform_data.a")])
        )
        .await,
        "ok"
    );
    let refused = env
        .commit(
            su,
            &ws,
            None,
            "nobody",
            json!([journal(&ws, &late, "terraform_data.c")]),
        )
        .await;
    assert!(refused.starts_with("OXW10"), "{refused}");
    // Journal clears alone always pass.
    let clear = json!([{"op": "journal_clear", "address": "terraform_data.b"}]);
    assert_eq!(env.commit(su, &ws, Some(&late), "late", clear).await, "ok");
    // A sync and an export pass in every guarded state.
    for op in ["sync", "state export"] {
        let h = format!("h-{}", op.replace(' ', "-"));
        let run = env.run(su, &ws, &h, op).await;
        env.lock(
            su,
            &ws,
            &h,
            &format!("terraform_data.{}", op.replace(' ', "_")),
        )
        .await;
        assert_eq!(
            env.commit(
                su,
                &ws,
                Some(&run),
                &h,
                json!([journal(&ws, &run, "terraform_data.x")])
            )
            .await,
            "ok",
            "{op}"
        );
    }
    // Recovery: refused in hand_back_pending, allowed in source_written.
    let rec = env.run(su, &ws, "rec", "state recover").await;
    env.lock(su, &ws, "rec", "terraform_data.r").await;
    let ops = json!([journal(&ws, &rec, "terraform_data.r")]);
    assert!(env
        .commit(su, &ws, Some(&rec), "rec", ops.clone())
        .await
        .starts_with("OXW10"));
    env.exec(&format!(
        "UPDATE migration_records SET state = 'source_written' WHERE id = '{m}'"
    ))
    .await;
    assert_eq!(env.commit(su, &ws, Some(&rec), "rec", ops).await, "ok");
    // Pins have no run: refused while guarded. Adopt-lineage and outputs of a late run too.
    let pin = sql(
        su,
        &format!(
            "SELECT {}('{ws}', 'c', NULL, false, NULL)",
            env.f("oxid_set_pin")
        ),
    )
    .await;
    assert!(pin.starts_with("OXW10"), "{pin}");
    let adopt = sql(
        su,
        &format!(
            "SELECT {}('{ws}', '{late}', 'late', NULL, 0, false)",
            env.f("oxid_adopt_lineage")
        ),
    )
    .await;
    assert!(adopt.starts_with("OXW10"), "{adopt}");
    let outputs =
        json!([{"op": "set", "module_path": "", "name": "o", "value": "1", "sensitive": false}]);
    let set = sql(
        su,
        &format!(
            "SELECT {}('{ws}', '{late}', 'late', false, {})",
            env.f("oxid_set_outputs"),
            lit(&outputs)
        ),
    )
    .await;
    assert!(set.starts_with("OXW10"), "{set}");
    let set = sql(
        su,
        &format!(
            "SELECT {}('{ws}', '{early}', 'early', false, {})",
            env.f("oxid_set_outputs"),
            lit(&outputs)
        ),
    )
    .await;
    assert_eq!(set, "ok");
    // The record ended: everything passes again.
    env.exec(&format!(
        "UPDATE migration_records SET state = 'oxid_owned' WHERE id = '{m}'"
    ))
    .await;
    assert_eq!(
        env.commit(
            su,
            &ws,
            Some(&late),
            "late",
            json!([journal(&ws, &late, "terraform_data.b")])
        )
        .await,
        "ok"
    );
    let pin = sql(
        su,
        &format!(
            "SELECT {}('{ws}', 'c', NULL, false, NULL)",
            env.f("oxid_set_pin")
        ),
    )
    .await;
    assert_eq!(pin, "ok");
    // Through the backend the refusal is `migration_in_progress`.
    env.exec(&format!("UPDATE migration_records SET state = 'hand_back_pending', state_changed_at = clock_timestamp() WHERE id = '{m}'")).await;
    let e = backend_write(&env.admin, &ws, "terraform_data.z")
        .await
        .unwrap_err();
    assert_eq!(code(&e), "migration_in_progress", "{e:#}");
    env.drop().await;
}

/// A commit racing a put (design 0010, 5.3): while a put moving the record to
/// `source_written` is in flight, a commit whose locks came after the put's clock waits for it
/// (the guard's FOR KEY SHARE against the put's FOR UPDATE) and is refused once it commits,
/// instead of passing on the old state.
#[tokio::test]
async fn guard_waits_for_a_put_in_flight() {
    let Some(env) = Env::new().await else { return };
    let ws = env.workspace("prod").await;
    env.exec(&format!(
        "INSERT INTO migration_records (id, workspace_id, state, active, source_json,
            last_event_at, created_at, updated_at, state_changed_at)
         VALUES ('m1', '{ws}', 'oxid_owned', true, '{{}}', now(), now(), now(), now())"
    ))
    .await;
    let late = env.run(&env.su, &ws, "late", "apply").await;
    let other = pool(&with_path(&env.url, &env.schema)).await;
    let mut put = other.begin().await.unwrap();
    let rec = json!({"id": "m1", "workspace_id": ws, "state": "source_written",
                     "active": true, "source_json": {}});
    sqlx::raw_sql(&format!(
        "SELECT {}('{ws}', {}, 1)",
        env.f("oxid_put_migration_record"),
        lit(&rec)
    ))
    .execute(&mut *put)
    .await
    .unwrap();
    env.lock(&env.su, &ws, "late", "terraform_data.a").await;
    let q = format!(
        "SELECT {}('{ws}', '{late}', 'late', false, {})",
        env.f("oxid_commit"),
        lit(&json!([journal(&ws, &late, "terraform_data.a")]))
    );
    let su = env.su.clone();
    let commit = tokio::spawn(async move { sql(&su, &q).await });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(!commit.is_finished(), "the commit did not wait for the put");
    put.commit().await.unwrap();
    let refused = commit.await.unwrap();
    assert!(
        refused.starts_with("OXW10") && refused.contains("source_written"),
        "{refused}"
    );
    other.close().await;
    env.drop().await;
}

/// A login granted table rights after the version 4 install has no copied grant on
/// migration_records: its writes are refused with a message naming the grant.
#[tokio::test]
async fn guard_names_a_missing_grant() {
    let Some(env) = Env::new().await else { return };
    let ws = env.workspace("prod").await;
    let (_, url) = env
        .login(
            "late",
            &format!(
                "GRANT USAGE ON SCHEMA {s} TO {{r}}; GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {s} TO {{r}}; \
                 REVOKE ALL ON {s}.migration_records FROM {{r}}; GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA {s} TO {{r}}",
                s = env.schema
            ),
        )
        .await;
    let p = pool(&with_path(&url, &env.schema)).await;
    let run = env.run(&p, &ws, "h", "apply").await;
    let refused = env
        .commit(
            &p,
            &ws,
            Some(&run),
            "h",
            json!([journal(&ws, &run, "terraform_data.a")]),
        )
        .await;
    assert!(
        refused.starts_with("42501")
            && refused.contains("migration_records")
            && refused.contains("oxid state migrate"),
        "{refused}"
    );
    // The remedy named: the owner's `oxid state migrate`, with nothing pending, copies them.
    assert!(env.admin.migrate(false).await.unwrap().is_empty());
    let ops = json!([journal(&ws, &run, "terraform_data.a")]);
    assert_eq!(env.commit(&p, &ws, Some(&run), "h", ops).await, "ok");
    p.close().await;
    env.drop().await;
}

/// Older clients' writes are noted (client '' without `oxid.client`, a malformed one as it
/// is), once an hour per row; a current client's are not; a sighting that fails never fails
/// the write; `older_client_seen` reads them.
#[tokio::test]
async fn older_clients_are_noted() {
    let Some(env) = Env::new().await else { return };
    let ws = env.workspace("prod").await;
    let su = &env.su;
    let run = env.run(su, &ws, "h", "apply").await;
    env.lock(su, &ws, "h", "terraform_data.a").await;
    let commit = |client: Option<&str>| {
        let set = client.map_or(String::new(), |c| {
            format!("SELECT set_config('oxid.client', '{c}', true);")
        });
        format!(
            "BEGIN; {set} SELECT {}('{ws}', '{run}', 'h', false, {}); COMMIT",
            env.f("oxid_commit"),
            lit(&json!([journal(&ws, &run, "terraform_data.a")]))
        )
    };
    let seen = || async {
        rows(
            su,
            "SELECT client, last_seen FROM client_sightings ORDER BY client",
        )
        .await
    };
    for c in [
        Some("0.11.4"),
        Some("0.11.4-rc.1"),
        Some("0.12.0"),
        Some("1.0.0"),
    ] {
        assert_eq!(sql(su, &commit(c)).await, "ok");
    }
    assert!(seen().await.is_empty());
    for c in [None, Some("0.11.3"), Some("garbage")] {
        assert_eq!(sql(su, &commit(c)).await, "ok");
    }
    let first = seen().await;
    let clients: Vec<&str> = first
        .iter()
        .map(|r| r["client"].as_str().unwrap())
        .collect();
    assert_eq!(clients, ["", "0.11.3", "garbage"]);
    // Within the hour: not upserted again.
    assert_eq!(sql(su, &commit(None)).await, "ok");
    assert_eq!(seen().await, first);
    // An hour old: upserted.
    env.exec(
        "UPDATE client_sightings SET last_seen = last_seen - interval '2 hours' WHERE client = ''",
    )
    .await;
    assert_eq!(sql(su, &commit(None)).await, "ok");
    assert_ne!(seen().await[0]["last_seen"], first[0]["last_seen"]);
    // The backend's own writes carry its version: not noted.
    env.exec("DELETE FROM client_sightings").await;
    backend_write(&env.admin, &ws, "terraform_data.y")
        .await
        .unwrap();
    assert_eq!(seen().await.is_empty(), this_build_is_current());
    // The read.
    env.exec("DELETE FROM client_sightings").await;
    assert_eq!(sql(su, &commit(Some("0.11.2"))).await, "ok");
    let got = env.admin.older_client_seen(&ws, 604800).await.unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].client.as_deref(), Some("0.11.2"));
    // A sighting that cannot be written (no grant) does not fail the write.
    let (_, url) = env
        .login(
            "w",
            &format!(
                "GRANT USAGE ON SCHEMA {s} TO {{r}}; GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {s} TO {{r}}; \
                 GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA {s} TO {{r}}; REVOKE ALL ON {s}.client_sightings FROM {{r}}",
                s = env.schema
            ),
        )
        .await;
    let p = pool(&with_path(&url, &env.schema)).await;
    let run3 = env.run(&p, &ws, "w", "apply").await;
    assert_eq!(
        env.commit(
            &p,
            &ws,
            Some(&run3),
            "w",
            json!([journal(&ws, &run3, "terraform_data.w")])
        )
        .await,
        "ok"
    );
    p.close().await;
    env.drop().await;
}

/// Plan keys (design 0010, 12.4): made once and kept; a read-only login and a read-only
/// database read an existing one and are refused only when one would be made.
#[tokio::test]
async fn plan_keys_are_made_once_and_read_anywhere() {
    let Some(env) = Env::new().await else { return };
    let ws = env.workspace("prod").await;
    let none = env.workspace("empty").await;
    let k = env.admin.plan_key(&ws).await.unwrap().unwrap();
    assert_eq!(k.len(), 32);
    assert_eq!(env.admin.plan_key(&ws).await.unwrap().unwrap(), k);
    let other = PostgresBackend::connect(&env.url, &env.schema)
        .await
        .unwrap();
    other.initialize().await.unwrap();
    assert_eq!(other.plan_key(&ws).await.unwrap().unwrap(), k);
    // Without `may_create`, none is made.
    let q = format!("SELECT {}('{none}', false)", env.f("oxid_plan_key"));
    assert_eq!(scalar(&env.su, &q[7..]).await, Value::Null);
    // A writer login whose transactions are read-only.
    let (role, url) = env
        .login(
            "ro",
            &format!(
                "GRANT USAGE ON SCHEMA {s} TO {{r}}; GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {s} TO {{r}}; \
                 GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA {s} TO {{r}}; ALTER ROLE {{r}} SET default_transaction_read_only = on",
                s = env.schema
            ),
        )
        .await;
    let ro = PostgresBackend::connect(&url, &env.schema).await.unwrap();
    ro.initialize_read().await.unwrap();
    assert!(!ro.may_write(), "{role}");
    assert_eq!(ro.plan_key(&ws).await.unwrap().unwrap(), k);
    let err = ro.plan_key(&none).await.unwrap_err();
    assert_eq!(code(&err), "write_not_permitted", "{err:#}");
    // A database a newer oxid marked read-only for this one.
    let core = env!("CARGO_PKG_VERSION").split('-').next().unwrap();
    let marker = json!({"oxid_compat": 1, "min_read": core, "min_write": "99.0.0", "note": "test"});
    env.exec(&format!(
        "INSERT INTO schema_migrations VALUES (14, now()); INSERT INTO schema_version VALUES (14, now(), '{marker}')"
    ))
    .await;
    let newer = PostgresBackend::connect(&env.url, &env.schema)
        .await
        .unwrap();
    newer.initialize_read().await.unwrap();
    assert_eq!(newer.plan_key(&ws).await.unwrap().unwrap(), k);
    let err = newer.plan_key(&none).await.unwrap_err();
    assert_eq!(code(&err), "schema_too_new", "{err:#}");
    assert_eq!(
        scalar(
            &env.su,
            &format!("(SELECT count(*) FROM plan_keys WHERE workspace_id = '{none}')")
        )
        .await,
        json!(0)
    );
    env.drop().await;
}

/// `workspace delete` (design 0010, 4.5, 5.1): refused while a record past `assessed` is
/// active; a workspace with only `assessed` or ended records goes with them; 0.11.3's
/// function fails on the foreign key and deletes nothing.
#[tokio::test]
async fn delete_workspace_v4_and_restrict() {
    let Some(env) = Env::new().await else { return };
    let busy = env.workspace("busy").await;
    env.record(&busy, "snapshotted").await;
    let err = env.admin.delete_workspace("busy").await.unwrap_err();
    assert_eq!(code(&err), "migration_in_progress", "{err:#}");
    let old = sql(
        &env.su,
        &format!("SELECT {}('busy')", env.f("oxid_delete_workspace")),
    )
    .await;
    assert!(
        old.starts_with("23503") && old.contains("migration_records_workspace_fk"),
        "{old}"
    );
    assert!(env.admin.get_workspace("busy").await.unwrap().is_some());
    let done = env.workspace("done").await;
    env.record(&done, "aborted").await;
    env.record(&done, "assessed").await;
    env.admin.delete_workspace("done").await.unwrap();
    assert!(env.admin.get_workspace("done").await.unwrap().is_none());
    assert_eq!(
        scalar(
            &env.su,
            &format!("(SELECT count(*) FROM migration_records WHERE workspace_id = '{done}')")
        )
        .await,
        json!(0)
    );
    // Unknown: nothing to do, as in version 3.
    env.admin.delete_workspace("nope").await.unwrap();
    env.drop().await;
}

/// Grants (design 0010, 4.5, 5.1): the install copies, from `resources`, EXECUTE and the side
/// tables' rights (a read-only login gets the record read, never the plan keys); after
/// `setup-roles` the new API functions are definers for the writers (the reads and the plan
/// key for planners too), never PUBLIC, `plan_keys` and `client_sightings` stay private, and a
/// reporting login that reads `resources` reads the record.
#[tokio::test]
async fn grants_before_and_after_setup_roles() {
    let Some(env) = Env::new().await else { return };
    let ws = env.workspace("prod").await;
    let s = env.schema.clone();
    let (w, w_url) = env
        .login("w", &format!("GRANT USAGE ON SCHEMA {s} TO {{r}}; GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {s} TO {{r}}"))
        .await;
    let (r, r_url) = env
        .login("r", &format!("GRANT USAGE ON SCHEMA {s} TO {{r}}; GRANT SELECT ON ALL TABLES IN SCHEMA {s} TO {{r}}"))
        .await;
    env.exec(&format!(
        "REVOKE ALL ON {s}.migration_records, {s}.plan_keys, {s}.client_sightings FROM {w}, {r}"
    ))
    .await;
    env.reinstall().await;
    let tp =
        |who: &str, t: &str, p: &str| format!("has_table_privilege('{who}', '{s}.{t}', '{p}')");
    let fp = |who: &str, f: &str| format!("has_function_privilege('{who}', '{s}.{f}', 'EXECUTE')");
    for (t, p) in [
        ("migration_records", "INSERT"),
        ("plan_keys", "INSERT"),
        ("client_sightings", "INSERT"),
    ] {
        assert_eq!(scalar(&env.su, &tp(&w, t, p)).await, json!(true), "{t}");
    }
    assert_eq!(
        scalar(&env.su, &tp(&r, "migration_records", "SELECT")).await,
        json!(true)
    );
    for t in ["plan_keys", "client_sightings"] {
        assert_eq!(
            scalar(&env.su, &tp(&r, t, "SELECT")).await,
            json!(false),
            "{t}"
        );
    }
    assert_eq!(
        scalar(&env.su, &fp(&r, "oxid_migration_record(text)")).await,
        json!(true)
    );
    assert_eq!(
        scalar(
            &env.su,
            &fp(&r, "oxid_put_migration_record(text, jsonb, bigint)")
        )
        .await,
        json!(false)
    );
    for f in [
        "oxid_migration_record(text)",
        "oxid_plan_key(text, boolean)",
        "oxid__note_client(text)",
    ] {
        assert_eq!(scalar(&env.su, &fp("public", f)).await, json!(false), "{f}");
    }
    // The second login writes (guard and sighting) and puts; the reader reads the record.
    let wb = PostgresBackend::connect(&w_url, &s).await.unwrap();
    wb.initialize().await.unwrap();
    backend_write(&wb, &ws, "terraform_data.w").await.unwrap();
    wb.put_migration_record(&record_row("m1", &ws, "assessed"), None)
        .await
        .unwrap();
    assert!(wb.plan_key(&ws).await.unwrap().is_some());
    let rb = PostgresBackend::connect(&r_url, &s).await.unwrap();
    rb.initialize_read().await.unwrap();
    assert_eq!(rb.migration_record(&ws).await.unwrap().unwrap().id, "m1");
    drop((wb, rb));

    // After setup-roles.
    env.admin.setup_roles().await.unwrap();
    let database: String = scalar(&env.su, "current_database()::text")
        .await
        .as_str()
        .unwrap()
        .to_string();
    let writers = oxid::state::postgres::roles::writers_role_name(&database, &s);
    let planners = oxid::state::postgres::roles::planners_role_name(&database, &s);
    let rows_ = rows(
        &env.su,
        &format!(
            "SELECT p.proname::text AS f, p.prosecdef AS definer,
            has_function_privilege('{writers}', p.oid, 'EXECUTE') AS writers,
            has_function_privilege('public', p.oid, 'EXECUTE') AS public
         FROM pg_proc p WHERE p.pronamespace = '{s}'::regnamespace
           AND p.proname IN ('oxid_migration_record', 'oxid_put_migration_record', 'oxid_plan_key',
             'oxid_older_client_seen', 'oxid_delete_workspace_v4', 'oxid__note_client',
             'oxid__migration_guard', 'oxid__migration_edge', 'oxid__client_current') ORDER BY 1"
        ),
    )
    .await;
    for row in &rows_ {
        let api = !row["f"].as_str().unwrap().starts_with("oxid__");
        assert_eq!(row["definer"], json!(api), "{row}");
        assert_eq!(row["writers"], json!(api), "{row}");
        assert_eq!(row["public"], json!(false), "{row}");
    }
    for (t, readable) in [
        ("migration_records", true),
        ("plan_keys", false),
        ("client_sightings", false),
    ] {
        assert_eq!(
            scalar(&env.su, &tp(&writers, t, "SELECT")).await,
            json!(readable),
            "{t}"
        );
        assert_eq!(
            scalar(&env.su, &tp(&writers, t, "INSERT")).await,
            json!(false),
            "{t}"
        );
    }
    // A writer scoped narrower than the whole workspace may not put a record.
    let (ms, ms_url) = env.login("ms", "").await;
    let narrow = ScopeSpec {
        workspace: Some("prod".into()),
        module: Some("module.x".into()),
        ..Default::default()
    };
    env.admin
        .grant_writer(&ms, &narrow, None, true)
        .await
        .unwrap();
    let mb = PostgresBackend::connect(&ms_url, &s).await.unwrap();
    mb.initialize().await.unwrap();
    let err = mb
        .put_migration_record(&record_row("m9", &ws, "aborted"), Some(1))
        .await
        .unwrap_err();
    assert_eq!(code(&err), "write_not_permitted", "{err:#}");
    drop(mb);
    // A planner (made with this oxid) reads the record and the plan key.
    let (pl, pl_url) = env.login("pl", "").await;
    let spec = ScopeSpec {
        workspace: Some("prod".into()),
        plan_only: true,
        ..Default::default()
    };
    env.admin
        .grant_writer(&pl, &spec, None, true)
        .await
        .unwrap();
    for f in [
        "oxid_migration_record(text)",
        "oxid_plan_key(text, boolean)",
    ] {
        assert_eq!(scalar(&env.su, &fp(&planners, f)).await, json!(true), "{f}");
    }
    // Older clients' sightings are for writers (freeze, cutover, handback) only.
    let f = "oxid_older_client_seen(text, double precision)";
    assert_eq!(scalar(&env.su, &fp(&planners, f)).await, json!(false));
    let pb = PostgresBackend::connect(&pl_url, &s).await.unwrap();
    pb.initialize_read().await.unwrap();
    assert_eq!(pb.migration_record(&ws).await.unwrap().unwrap().id, "m1");
    let k = pb.plan_key(&ws).await.unwrap().unwrap();
    // A planner's `plan -out` makes the key when there is none (a definer write).
    env.exec("DELETE FROM plan_keys").await;
    let made = pb.plan_key(&ws).await.unwrap().unwrap();
    assert_ne!(made, k);
    assert_eq!(pb.plan_key(&ws).await.unwrap().unwrap(), made);
    drop(pb);
    // A reporting login granted SELECT on resources after setup-roles: the next harden
    // (grant-writer here) gives it the record read.
    let (rep, _) = env
        .login(
            "rep",
            &format!("GRANT USAGE ON SCHEMA {s} TO {{r}}; GRANT SELECT ON {s}.resources TO {{r}}"),
        )
        .await;
    env.admin
        .grant_writer(&pl, &spec, None, true)
        .await
        .unwrap();
    assert_eq!(
        scalar(&env.su, &tp(&rep, "migration_records", "SELECT")).await,
        json!(true)
    );
    assert_eq!(
        scalar(&env.su, &fp(&rep, "oxid_migration_record(text)")).await,
        json!(true)
    );
    assert_eq!(
        scalar(&env.su, &fp(&rep, "oxid_plan_key(text, boolean)")).await,
        json!(false)
    );
    // The owner role owns the side tables, and migrates again (the regression of 3982f0f).
    let owners = rows(&env.su, &format!("SELECT DISTINCT tableowner AS o FROM pg_tables WHERE schemaname = '{s}' AND tablename IN ('migration_records', 'plan_keys', 'client_sightings')")).await;
    assert_eq!(
        owners,
        vec![json!({"o": oxid::state::postgres::roles::owner_role_name(&database, &s)})]
    );
    env.reinstall().await;
    env.drop().await;
}

/// A plan-only group that lacks a version 4 read (one 0.11.3's `grant-writer -plan-only` made
/// or hardened after the install) is warned of at open, naming the fix.
#[tokio::test]
async fn old_planners_group_is_warned() {
    let Some(env) = Env::new().await else { return };
    env.workspace("default").await;
    env.admin.setup_roles().await.unwrap();
    let (pl, _) = env.login("pl", "").await;
    let spec = ScopeSpec {
        workspace: Some("default".into()),
        plan_only: true,
        ..Default::default()
    };
    env.admin
        .grant_writer(&pl, &spec, None, true)
        .await
        .unwrap();
    let db = project::Db::Pg {
        url: env.url.clone(),
        schema: env.schema.clone(),
    };
    let p = project::Project::new(&db, ONE);
    let quiet = p.run(&["init"], &[]);
    assert!(
        !project::text(&quiet).contains("plan-only group"),
        "{}",
        project::text(&quiet)
    );
    let database = scalar(&env.su, "current_database()::text").await;
    let planners =
        oxid::state::postgres::roles::planners_role_name(database.as_str().unwrap(), &env.schema);
    env.exec(&format!(
        "REVOKE EXECUTE ON FUNCTION {} FROM {planners}",
        env.f("oxid_plan_key(text, boolean)")
    ))
    .await;
    let warned = project::text(&p.run(&["state", "list"], &[]));
    assert!(
        warned.contains("may not run oxid_plan_key") && warned.contains("grant-writer"),
        "{warned}"
    );
    std::mem::forget(db); // env.drop() drops the schema (Db would block inside this runtime)
    env.drop().await;
}

/// Design 0010, 10.5: lock reclaim stays a DELETE (the function body), and a holder whose
/// lock was reclaimed cannot commit.
#[tokio::test]
async fn reclaimed_lock_cannot_commit() {
    let body = include_str!("../src/state/postgres_functions.sql");
    let lock = &body[body.find("FUNCTION @S@.oxid_lock(").unwrap()..];
    let lock = &lock[..lock.find("END $f$;").unwrap()];
    assert!(lock.contains("DELETE FROM @S@.resource_locks l\n    WHERE l.workspace_id = ws AND l.expires_at IS NOT NULL AND l.expires_at < ts"));
    assert!(!lock.contains("UPDATE @S@.resource_locks"));
    let Some(env) = Env::new().await else { return };
    let ws = env.workspace("prod").await;
    // Before setup-roles, a login with table rights of its own: fenced on its holder.
    let (_, url) = env
        .login(
            "w",
            &format!(
                "GRANT USAGE ON SCHEMA {s} TO {{r}}; GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {s} TO {{r}}; \
                 GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA {s} TO {{r}}",
                s = env.schema
            ),
        )
        .await;
    let p = pool(&with_path(&url, &env.schema)).await;
    let a = env.run(&p, &ws, "a", "apply").await;
    env.lock(&p, &ws, "a", "terraform_data.x").await;
    env.exec("UPDATE resource_locks SET expires_at = clock_timestamp() - interval '1 second'")
        .await;
    let b = env.run(&p, &ws, "b", "apply").await;
    env.lock(&p, &ws, "b", "terraform_data.x").await;
    let q = |run: &str, holder: &str| {
        format!(
            "SELECT {}('{ws}', '{run}', '{holder}', true, {})",
            env.f("oxid_commit"),
            lit(&json!([journal(&ws, run, "terraform_data.x")]))
        )
    };
    let refused = sql(&p, &q(&a, "a")).await;
    assert!(refused.starts_with("OXW02"), "{refused}");
    assert_eq!(sql(&p, &q(&b, "b")).await, "ok");
    p.close().await;
    env.drop().await;
}

// ─── 0.11.3 on a version 4 database (design 0010, 15, 18.1 M8.1d) ───

/// The released 0.11.3 binary, or `None` (skipped).
fn previous() -> Option<String> {
    let Ok(prev) = std::env::var("OXID_PREV_BIN") else {
        eprintln!("skipped: OXID_PREV_BIN unset (the released 0.11.3 binary)");
        return None;
    };
    let version = Command::new(&prev).arg("version").output().unwrap();
    if !String::from_utf8_lossy(&version.stdout).starts_with("oxid v0.11.3") {
        eprintln!("skipped: OXID_PREV_BIN is not oxid 0.11.3");
        return None;
    }
    Some(prev)
}

/// `args` run by 0.11.3 in `p`, with `p`'s environment.
fn old(prev: &str, p: &project::Project, args: &[&str]) -> std::process::Output {
    let ours = p.cmd(args, &[]);
    let mut cmd = Command::new(prev);
    cmd.current_dir(p.path()).args(ours.get_args());
    for (k, v) in ours.get_envs() {
        match v {
            Some(v) => cmd.env(k, v),
            None => cmd.env_remove(k),
        };
    }
    cmd.output().unwrap()
}

const ONE: &str = "resource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\n";
const TWO: &str = "resource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\nresource \"terraform_data\" \"b\" {}\n";
const THREE: &str = "resource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\nresource \"terraform_data\" \"b\" {}\nresource \"terraform_data\" \"c\" {}\n";

/// 0.11.3 on a database this build installed version 4 in: init, plan, apply, state list and
/// query work and install nothing; each write is noted; `setup-roles` refuses (unknown
/// functions) until run with this build, after which 0.11.3 still applies; its commit after a
/// record moved to `hand_back_pending` is refused (OXW10); its `workspace delete` of a
/// workspace with a record fails on the foreign key and deletes nothing.
#[test]
fn previous_on_functions_v4() {
    let Some(prev) = previous() else { return };
    let Some(db) = project::Db::pg() else { return };
    let mut p = project::Project::new(&db, ONE);
    p.ok(&["init"]);
    let version = || {
        p.query("SELECT obj_description('oxid_commit(text,text,text,boolean,jsonb)'::regprocedure, 'pg_proc')")
    };
    assert_eq!(version(), [Some("oxid write functions 4".to_string())]);
    project::ok(old(&prev, &p, &["init"]));
    assert!(project::ok(old(&prev, &p, &["plan"])).contains("terraform_data.a"));
    project::ok(old(&prev, &p, &["apply", "-auto-approve"]));
    let listed = project::ok(old(&prev, &p, &["state", "list"]));
    assert!(listed.contains("terraform_data.a"), "{listed}");
    // The query views (made by this build), read by 0.11.3.
    p.ok(&["state", "setup-query-role"]);
    let q = project::ok(old(&prev, &p, &["query", "SELECT address FROM resources"]));
    assert!(q.contains("terraform_data.a"), "{q}");
    assert_eq!(version(), [Some("oxid write functions 4".to_string())]);
    // Its writes are noted (no `oxid.client`); this build's are not.
    assert_eq!(
        p.query("SELECT client FROM client_sightings"),
        [Some(String::new())]
    );
    p.exec("DELETE FROM client_sightings");
    p.write("main.tf", TWO);
    p.ok(&["apply", "-auto-approve"]);
    assert_eq!(
        p.query("SELECT client FROM client_sightings").is_empty(),
        this_build_is_current()
    );
    // setup-roles: 0.11.3 refuses the schema; this build's runs; 0.11.3 applies after.
    let t = project::fails(old(&prev, &p, &["state", "setup-roles", "-auto-approve"]));
    assert!(t.contains("oxid did not make"), "{t}");
    p.ok(&["state", "setup-roles", "-auto-approve"]);
    p.write("main.tf", THREE);
    project::ok(old(&prev, &p, &["apply", "-auto-approve"]));
    assert!(p.ok(&["plan"]).contains("No changes"));
    // A record moved to hand_back_pending: 0.11.3's next apply locks after it and is refused.
    let ws = p.query("SELECT id FROM workspaces WHERE name = 'default'")[0]
        .clone()
        .unwrap();
    p.exec(&format!(
        "INSERT INTO migration_records (id, workspace_id, state, active, source_json, last_event_at,
            created_at, updated_at, state_changed_at)
         VALUES ('m1', '{ws}', 'hand_back_pending', true, '{{}}', now(), now(), now(), clock_timestamp())"
    ));
    p.write("main.tf", TWO);
    let t = project::fails(old(&prev, &p, &["apply", "-auto-approve"]));
    assert!(t.contains("hand_back_pending"), "{t}");
    assert!(
        p.query("SELECT address FROM resources WHERE address = 'terraform_data.c'")
            .len()
            == 1
    );
    // 0.11.3's workspace delete of a workspace with a record: the foreign key refuses it.
    p.exec("UPDATE migration_records SET state = 'source_owned', active = false");
    project::ok(old(&prev, &p, &["workspace", "new", "other"]));
    let other = p.query("SELECT id FROM workspaces WHERE name = 'other'")[0]
        .clone()
        .unwrap();
    p.exec(&format!(
        "INSERT INTO migration_records (id, workspace_id, state, active, source_json, last_event_at,
            created_at, updated_at, state_changed_at)
         VALUES ('m2', '{other}', 'assessed', true, '{{}}', now(), now(), now(), now())"
    ));
    p.set_env("OXID_WORKSPACE", "default");
    let t = project::fails(old(&prev, &p, &["workspace", "delete", "other"]));
    assert!(t.contains("migration_records"), "{t}");
    assert_eq!(
        p.query("SELECT count(*) FROM workspaces WHERE name = 'other'"),
        [Some("1".to_string())]
    );
    // This build deletes it (its record only `assessed`).
    p.ok(&["workspace", "delete", "other"]);
    assert!(p
        .query("SELECT id FROM workspaces WHERE name = 'other'")
        .is_empty());
}
