//! Design 0010 (4.1-4.4), owned by track S3: marker rows in `schema_version`, `ensure_known`'s
//! read-only access, unknown columns and tables in `oxid query`, views on a newer database, and
//! read-only PostgreSQL logins. SQLite, and PostgreSQL with `OXID_TEST_PG_URL` (own schema).

mod common;
#[path = "common/project.rs"]
mod project;

use std::collections::BTreeMap;

use oxid::state::backend::StateBackend;
use oxid::state::error::{Refused, StateError};
use oxid::state::migration::{
    ensure_known_as, known_column, SchemaAccess, KNOWN_COLUMNS, LATEST_VERSION,
};
use oxid::state::models::RunProvenance;
use oxid::state::side_tables::SIDE_TABLES;
use oxid::state::sqlite::SqliteBackend;
use project::{Db, Project};

const ONE: &str = "resource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\n";
const CHANGED: &str = "resource \"terraform_data\" \"a\" {\n  input = \"y\"\n}\n";
/// The migration a newer oxid would add.
const NEXT: i64 = LATEST_VERSION + 1;
/// Tables only PostgreSQL has (`setup-roles`).
const PG_ONLY: &[&str] = &["enforcement", "writer_scopes"];
const READ_ONLY: &str = "may read but not write";

fn marker(min_read: &str, min_write: &str) -> String {
    serde_json::json!({
        "oxid_compat": 1, "min_read": min_read, "min_write": min_write,
        "note": "resource identity column",
    })
    .to_string()
}

/// This oxid's version and the next patch release.
fn this() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

/// The highest `min_write` this oxid writes: its own version, or for a pre-release (which may
/// lack what its release writes, design 0010, 4.1) the previous patch.
fn writes_at() -> String {
    let Some((core, _)) = this().split_once('-') else {
        return this().to_string();
    };
    let (rest, patch) = core.rsplit_once('.').unwrap();
    format!("{rest}.{}", patch.parse::<u64>().unwrap().saturating_sub(1))
}

fn next_patch() -> String {
    let core = this().split('-').next().unwrap();
    let (rest, patch) = core.rsplit_once('.').unwrap();
    format!("{rest}.{}", patch.parse::<u64>().unwrap() + 1)
}

fn marks(description: Option<&str>) -> BTreeMap<i64, Option<String>> {
    BTreeMap::from([(NEXT, description.map(str::to_string))])
}

fn dbs() -> Vec<Db> {
    let mut dbs = vec![Db::Sqlite];
    dbs.extend(Db::pg());
    dbs
}

fn schema_of(p: &Project) -> Option<String> {
    (p.env.iter())
        .find(|(k, _)| k == "OXID_DATABASE_SCHEMA")
        .map(|(_, v)| v.clone())
}

/// `project::pg_run` off the async runtime (it runs its own).
fn sql(url: &str, schema: Option<&str>, text: &str) -> Result<Vec<Option<String>>, String> {
    let (url, schema, text) = (
        url.to_string(),
        schema.map(str::to_string),
        text.to_string(),
    );
    std::thread::spawn(move || project::pg_run(&url, schema.as_deref(), &text))
        .join()
        .unwrap()
}

/// A newer oxid's migration `NEXT`, with `description` as its `schema_version` row (none: no
/// row).
fn craft(p: &Project, description: Option<&str>) {
    p.exec(&format!(
        "INSERT INTO schema_migrations (version, applied_at) VALUES ({NEXT}, '2027-01-01T00:00:00Z')"
    ));
    if let Some(d) = description {
        p.exec(&format!(
            "INSERT INTO schema_version (version, applied_at, description) \
             VALUES ({NEXT}, '2027-01-01T00:00:00Z', '{d}')"
        ));
    }
}

fn uncraft(p: &Project) {
    p.exec(&format!(
        "DELETE FROM schema_version WHERE version = {NEXT}; \
         DELETE FROM schema_migrations WHERE version = {NEXT}"
    ));
}

#[test]
fn markers_decide_what_this_oxid_may_do() {
    let applied: Vec<i64> = (1..=NEXT).collect();
    let access = |m: &BTreeMap<i64, Option<String>>, this: &str| ensure_known_as(&applied, m, this);
    let both = marks(Some(&marker("0.11.4", "0.11.4")));
    assert_eq!(access(&both, "0.11.4").unwrap(), SchemaAccess::ReadWrite);
    let read = marks(Some(&marker("0.11.4", "0.11.5")));
    assert_eq!(
        access(&read, "0.11.4").unwrap(),
        SchemaAccess::ReadOnly {
            versions: vec![NEXT],
            min_write: "0.11.5".into()
        }
    );
    // A pre-release reads as its release, but writes only a schema whose min_write it is past.
    let ro = |min_write: &str| SchemaAccess::ReadOnly {
        versions: vec![NEXT],
        min_write: min_write.into(),
    };
    assert_eq!(access(&read, "0.11.5-rc.1").unwrap(), ro("0.11.5"));
    assert_eq!(access(&both, "0.11.4-rc.2").unwrap(), ro("0.11.4"));
    assert_eq!(
        access(&both, "0.11.5-rc.1").unwrap(),
        SchemaAccess::ReadWrite
    );
    let newer = marks(Some(&marker("0.11.5", "0.11.5")));
    assert_eq!(access(&newer, "0.11.5-rc.1").unwrap(), ro("0.11.5"));
    assert_eq!(
        access(&both, "0.11.4+build.7").unwrap(),
        SchemaAccess::ReadWrite
    );
    // Refused as before markers: a newer min_read, no row, no marker, another marker format.
    let refused = [
        marks(Some(&marker("0.11.5", "0.11.5"))),
        BTreeMap::new(),
        marks(None),
        marks(Some("resource identity column")),
        marks(Some(&marker("0.11", "0.11.4"))),
        marks(Some(
            &serde_json::json!({"oxid_compat": 2, "min_read": "0.11.4", "min_write": "0.11.4"})
                .to_string(),
        )),
    ];
    for m in refused {
        let e = access(&m, "0.11.4").unwrap_err();
        assert!(
            matches!(e.downcast_ref::<StateError>(), Some(StateError::SchemaTooNew { found, .. }) if *found == NEXT),
            "{m:?}: {e:#}"
        );
    }
    let e = access(&marks(Some(&marker("0.11.5", "0.11.5"))), "0.11.4").unwrap_err();
    assert!(
        format!("{e:#}").contains("resource identity column"),
        "{e:#}"
    );
    // Known versions need no row; the newest min_write of several wins.
    let known: Vec<i64> = (1..=LATEST_VERSION).collect();
    assert_eq!(
        ensure_known_as(&known, &BTreeMap::new(), "0.11.4").unwrap(),
        SchemaAccess::ReadWrite
    );
    let mut two = marks(Some(&marker("0.11.4", "0.11.6")));
    two.insert(NEXT + 1, Some(marker("0.11.4", "0.11.5")));
    let applied: Vec<i64> = (1..=NEXT + 1).collect();
    assert_eq!(
        ensure_known_as(&applied, &two, "0.11.4").unwrap(),
        SchemaAccess::ReadOnly {
            versions: vec![NEXT, NEXT + 1],
            min_write: "0.11.6".into()
        }
    );
    // Only the versions whose min_write this oxid does not meet are named.
    assert_eq!(
        ensure_known_as(&applied, &two, "0.11.5").unwrap(),
        SchemaAccess::ReadOnly {
            versions: vec![NEXT],
            min_write: "0.11.6".into()
        }
    );
}

/// Every kind of write fails `schema_too_new` in mode `read_only` (state, locks, runs,
/// workspaces, keys' neighbours), and reads work.
async fn refuses_writes(b: &dyn StateBackend, ws: &str) {
    assert_eq!(
        b.schema_access(),
        SchemaAccess::ReadOnly {
            versions: vec![NEXT],
            min_write: next_patch()
        }
    );
    assert!(b
        .list_workspaces()
        .await
        .unwrap()
        .iter()
        .any(|w| w.id == ws));
    let holder = "me@here pid=1 host=x id=y";
    let errors = [
        b.acquire_locks(ws, &["a.b".to_string()], holder, 60)
            .await
            .err(),
        b.start_run(ws, "apply", 1, &RunProvenance::default())
            .await
            .err(),
        b.create_workspace("other").await.err(),
        b.release_holder(ws, holder).await.err(),
        b.clear_outputs(ws, "", holder).await.err(),
        b.register_provider(ws, "x/y", "1.0").await.err(),
    ];
    for e in errors {
        let e = e.expect("a write on a read-only database");
        let r = e
            .downcast_ref::<Refused>()
            .unwrap_or_else(|| panic!("{e:#}"));
        assert_eq!(r.code, "schema_too_new");
        let d = r.details.as_ref().unwrap();
        assert_eq!(d["mode"], "read_only");
        assert_eq!(d["versions"], serde_json::json!([NEXT]));
        assert_eq!(d["min_write"], next_patch());
    }
}

#[tokio::test]
async fn read_only_backend_refuses_every_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("oxid.db");
    let path = path.to_str().unwrap();
    let ws = {
        let b = SqliteBackend::open(path).unwrap();
        b.initialize().await.unwrap();
        b.create_workspace("default").await.unwrap()
    };
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch(&format!(
        "INSERT INTO schema_migrations VALUES ({NEXT}, 'x'); \
         INSERT INTO schema_version VALUES ({NEXT}, 'x', '{}'); \
         DROP TABLE IF EXISTS migration_records",
        marker(this(), &next_patch())
    ))
    .unwrap();
    // The writer's open above made the side table; the read-only open must not remake it.
    let b = SqliteBackend::open(path).unwrap();
    b.initialize().await.unwrap();
    refuses_writes(&b, &ws).await;
    // No side table and no copy made on a newer database.
    let tables: i64 = conn
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE name = 'migration_records'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(tables, 0);

    #[cfg(feature = "postgres")]
    if let Some(url) = common::pg_url() {
        use oxid::state::postgres::PostgresBackend;
        let schema = format!("oxid_m_{}", uuid::Uuid::new_v4().simple());
        let b = PostgresBackend::connect(&url, &schema).await.unwrap();
        b.initialize().await.unwrap();
        let ws = b.create_workspace("default").await.unwrap();
        sql(
            &url,
            Some(&schema),
            &format!(
                "INSERT INTO schema_migrations VALUES ({NEXT}, now()); \
                 INSERT INTO schema_version VALUES ({NEXT}, now(), '{}')",
                marker(this(), &next_patch())
            ),
        )
        .unwrap();
        let b = PostgresBackend::connect(&url, &schema).await.unwrap();
        b.initialize().await.unwrap();
        refuses_writes(&b, &ws).await;
        let b = PostgresBackend::connect_with(&url, &schema, false)
            .await
            .unwrap();
        b.initialize_read().await.unwrap();
        refuses_writes(&b, &ws).await;
        sql(&url, None, &format!("DROP SCHEMA {schema} CASCADE")).unwrap();
    }
}

#[test]
fn read_only_database_reads_but_refuses_writes() {
    for db in dbs() {
        let p = Project::new(&db, ONE);
        p.ok(&["init"]);
        p.ok(&["apply", "-auto-approve"]);
        if db.is_pg() {
            p.ok(&["state", "setup-query-role"]);
            // PostgreSQL keeps the plan key in plan_keys: none yet, and making one is a write.
            craft(&p, Some(&marker(this(), &next_patch())));
            let t = p.fails(&["plan", "-out=p.plan"]);
            assert!(
                t.contains("no plan key yet, and none can be made on a read-only database"),
                "{t}"
            );
            assert!(t.contains(READ_ONLY), "{t}");
            uncraft(&p);
            p.ok(&["plan", "-out=p.plan"]);
        }
        craft(&p, Some(&marker(this(), &next_patch())));
        p.write("main.tf", CHANGED);
        assert!(p.ok(&["plan"]).contains("1 to change"));
        p.ok(&["plan", "-out=p.plan"]);
        assert!(p.ok(&["state", "list"]).contains("terraform_data.a"));
        p.ok(&["show", "p.plan"]);
        p.ok(&["show", "-json"]);
        assert!(p
            .ok(&["query", "SELECT address FROM resources"])
            .contains("terraform_data.a"));
        let t = p.fails(&["apply", "-auto-approve"]);
        assert!(t.contains(READ_ONLY), "{t}");
        let t = p.fails(&["apply", "-auto-approve", "-json"]);
        assert!(t.contains(r#""code":"schema_too_new""#), "{t}");
        assert!(t.contains(r#""mode":"read_only""#), "{t}");
        let t = p.fails(&["state", "rm", "terraform_data.a"]);
        assert!(t.contains(READ_ONLY), "{t}");
        assert_eq!(
            p.query("SELECT count(*) FROM resources"),
            [Some("1".into())]
        );
        // Its own oxid's migration (min_write this version): written as usual.
        uncraft(&p);
        craft(&p, Some(&marker(this(), &writes_at())));
        p.ok(&["apply", "-auto-approve"]);
    }
}

#[test]
fn unreadable_database_is_refused_as_before() {
    for db in dbs() {
        let p = Project::new(&db, ONE);
        p.ok(&["init"]);
        p.ok(&["apply", "-auto-approve"]);
        for description in [Some(marker(&next_patch(), &next_patch())), None] {
            craft(&p, description.as_deref());
            let t = p.fails(&["plan"]);
            assert!(t.contains("newer than this oxid"), "{t}");
            if description.is_some() {
                assert!(t.contains("resource identity column"), "{t}");
            }
            uncraft(&p);
        }
    }
}

#[test]
fn unknown_columns_and_tables_read_nothing() {
    for db in dbs() {
        let p = Project::new(&db, ONE);
        p.ok(&["init"]);
        p.ok(&["apply", "-auto-approve"]);
        p.exec(
            "ALTER TABLE resources ADD COLUMN secret_x TEXT; \
             UPDATE resources SET secret_x = 'hunter2'; \
             CREATE TABLE newer_things (id TEXT, secret TEXT); \
             INSERT INTO newer_things VALUES ('1', 'hunter2')",
        );
        if db.is_pg() {
            p.ok(&["state", "setup-query-role"]);
        }
        let t = p.ok(&[
            "query",
            "-format",
            "json",
            "SELECT address, secret_x FROM resources",
        ]);
        assert!(!t.contains("hunter2"), "{t}");
        assert!(
            t.contains(r#""secret_x": null"#) || t.contains(r#""secret_x":null"#),
            "{t}"
        );
        let o = p.run(&["query", "SELECT * FROM newer_things"], &[]);
        let t = project::text(&o);
        assert!(!t.contains("hunter2"), "{t}");
        match db.is_pg() {
            // No view of a table this oxid does not know.
            true => assert!(!o.status.success(), "{t}"),
            false => assert!(t.contains("No results."), "{t}"),
        }
    }
}

/// [`KNOWN_COLUMNS`] is every table and column of a fresh database of each backend, side tables
/// included once they exist there.
#[tokio::test]
async fn known_columns_match_a_fresh_database() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("oxid.db");
    SqliteBackend::open(path.to_str().unwrap())
        .unwrap()
        .initialize()
        .await
        .unwrap();
    let pairs: Vec<(String, String)> = rusqlite::Connection::open(&path)
        .unwrap()
        .prepare(
            "SELECT m.name, p.name FROM sqlite_master m, pragma_table_info(m.name) p \
             WHERE m.type = 'table' AND m.name NOT LIKE 'sqlite_%'",
        )
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    compare(&pairs, PG_ONLY, "SQLite");

    #[cfg(feature = "postgres")]
    if let Some(url) = common::pg_url() {
        use oxid::state::postgres::PostgresBackend;
        let schema = format!("oxid_k_{}", uuid::Uuid::new_v4().simple());
        let b = PostgresBackend::connect(&url, &schema).await.unwrap();
        b.initialize().await.unwrap();
        let rows = sql(
            &url,
            None,
            &format!(
                "SELECT table_name || ' ' || column_name FROM information_schema.columns \
                 WHERE table_schema = '{schema}'"
            ),
        )
        .unwrap();
        let pairs: Vec<(String, String)> = (rows.into_iter().flatten())
            .map(|r| {
                let (t, c) = r.split_once(' ').unwrap();
                (t.to_string(), c.to_string())
            })
            .collect();
        compare(
            &pairs,
            &["modules", "enforcement", "writer_scopes"],
            "PostgreSQL",
        );
        sql(&url, None, &format!("DROP SCHEMA {schema} CASCADE")).unwrap();
    }
}

/// `fresh` (table, column) pairs against [`KNOWN_COLUMNS`]; `absent` are tables this backend
/// may lack.
fn compare(fresh: &[(String, String)], absent: &[&str], backend: &str) {
    for (t, c) in fresh {
        assert!(
            known_column(t, c),
            "{backend}: {t}.{c} is not in KNOWN_COLUMNS"
        );
    }
    for (table, columns) in KNOWN_COLUMNS {
        let have: Vec<&str> = (fresh.iter())
            .filter(|(t, _)| t == table)
            .map(|(_, c)| c.as_str())
            .collect();
        if have.is_empty() {
            assert!(
                absent.contains(table) || SIDE_TABLES.contains(table),
                "{backend}: KNOWN_COLUMNS lists {table}, which a fresh database lacks"
            );
            continue;
        }
        let mut want: Vec<&str> = columns.to_vec();
        let mut have = have;
        want.sort_unstable();
        have.sort_unstable();
        assert_eq!(have, want, "{backend}: the columns of {table}");
    }
}

/// On a newer database the query views are never made again, even stale ones, and
/// `setup-query-role` is refused; this oxid's redaction body stays the one 0.11.3 knows.
#[test]
fn newer_database_keeps_its_views() {
    let Some(db) = Db::pg() else { return };
    let p = Project::new(&db, ONE);
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p.ok(&["state", "setup-query-role"]);
    let views = format!("{}_redacted", schema_of(&p).unwrap());
    let body = || {
        p.query(&format!(
            "SELECT prosrc FROM pg_proc WHERE proname = 'oxid_redact' \
             AND pronamespace = '{views}'::regnamespace"
        ))
    };
    // Pinned: 0.11.3 and this oxid never take each other's views for stale.
    let pinned = body();
    assert!(
        pinned[0]
            .as_deref()
            .unwrap()
            .contains("oxid query redaction body 4"),
        "{pinned:?}"
    );
    // Made by another oxid (its body lacks this one's marker).
    let def = p.query(&format!(
        "SELECT pg_get_functiondef(p.oid) FROM pg_proc p WHERE proname = 'oxid_redact' \
         AND pronamespace = '{views}'::regnamespace"
    ));
    let other = def[0]
        .as_deref()
        .unwrap()
        .replace("oxid query redaction body 4", "another oxid's body");
    p.exec(&other);
    let before = body();
    craft(&p, Some(&marker(this(), &writes_at())));
    p.write("main.tf", CHANGED);
    p.ok(&["apply", "-auto-approve"]);
    p.ok(&["plan"]);
    assert_eq!(
        body(),
        before,
        "the views were made again on a newer database"
    );
    let t = p.fails(&["state", "setup-query-role"]);
    assert!(t.contains("from a newer oxid"), "{t}");
    // Without the newer migration a write makes them again, as before (a read never does).
    uncraft(&p);
    p.ok(&["plan"]);
    assert_eq!(body(), before);
    p.ok(&["apply", "-auto-approve"]);
    assert!(body()[0]
        .as_deref()
        .unwrap()
        .contains("oxid query redaction body 4"));
}

/// A login of `url` as a new role, dropped with the guard.
struct Login {
    url: String,
    role: String,
    admin: String,
}

impl Login {
    /// A role that reads `schema`'s tables and may not write (`default_transaction_read_only`).
    fn read_only(admin: &str, schema: &str) -> Login {
        let role = format!(
            "oxid_ro_{}",
            &uuid::Uuid::new_v4().simple().to_string()[..12]
        );
        sql(
            admin,
            None,
            &format!(
                "CREATE ROLE {role} LOGIN PASSWORD 'pw'; \
                 GRANT USAGE ON SCHEMA {schema} TO {role}; \
                 GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO {role}; \
                 ALTER ROLE {role} SET default_transaction_read_only = on"
            ),
        )
        .unwrap();
        let (scheme, rest) = admin.split_once("://").unwrap();
        let host = rest.rsplit_once('@').map_or(rest, |(_, h)| h);
        Login {
            url: format!("{scheme}://{role}:pw@{host}"),
            role,
            admin: admin.to_string(),
        }
    }
}

impl Drop for Login {
    fn drop(&mut self) {
        let role = &self.role;
        let _ = sql(
            &self.admin,
            None,
            &format!("DROP OWNED BY {role}; DROP ROLE {role}"),
        );
    }
}

/// A read-only login's open reads and says it may not write; oxid's own login may.
#[cfg(feature = "postgres")]
#[tokio::test]
async fn read_only_login_may_not_write() {
    use oxid::state::postgres::PostgresBackend;
    let Some(url) = common::pg_url() else { return };
    let schema = format!("oxid_l_{}", uuid::Uuid::new_v4().simple());
    let b = PostgresBackend::connect(&url, &schema).await.unwrap();
    b.initialize().await.unwrap();
    assert!(b.may_write());
    let login = {
        let (url, schema) = (url.clone(), schema.clone());
        std::thread::spawn(move || Login::read_only(&url, &schema))
            .join()
            .unwrap()
    };
    let ro = PostgresBackend::connect_with(&login.url, &schema, false)
        .await
        .unwrap();
    ro.initialize_read().await.unwrap();
    assert!(!ro.may_write());
    assert_eq!(ro.schema_access(), SchemaAccess::ReadWrite);
    drop(ro);
    std::thread::spawn(move || drop(login)).join().unwrap();
    sql(&url, None, &format!("DROP SCHEMA {schema} CASCADE")).unwrap();
}

/// Read-only commands of a read-only PostgreSQL login work (design 0010, 4.4); a pending
/// migration is refused `migration_required` and nothing is migrated; a missing schema is
/// `not_initialized` and is not made.
#[test]
fn read_commands_run_no_ddl() {
    let Some(db) = Db::pg() else { return };
    let Db::Pg { url, schema } = &db else {
        unreachable!()
    };
    let mut p = Project::new(&db, ONE);
    p.write(
        "main.tf",
        &format!("{ONE}output \"o\" {{\n  value = terraform_data.a.input\n}}\n"),
    );
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    let login = Login::read_only(url, schema);
    let reads: &[&[&str]] = &[
        &["plan"],
        &["state", "list"],
        &["show", "-json"],
        &["output"],
        &["drift"],
    ];
    for args in reads {
        project::ok(p.run(args, &[("OXID_DATABASE_URL", login.url.as_str())]));
    }
    // A pending migration (crafted): refused, naming the command; nothing applied or made.
    p.exec("DELETE FROM schema_migrations WHERE version = 13");
    let objects = || {
        p.query(&format!(
            "SELECT (SELECT count(*) FROM pg_class WHERE relnamespace = '{schema}'::regnamespace) \
             || ' ' || (SELECT string_agg(p.proname || coalesce(obj_description(p.oid, 'pg_proc'), ''), \
             ',' ORDER BY p.oid) FROM pg_proc p WHERE pronamespace = '{schema}'::regnamespace)"
        ))
    };
    let before = objects();
    for args in reads {
        let t = project::fails(p.run(args, &[]));
        assert!(t.contains("oxid state migrate"), "{args:?}: {t}");
    }
    assert_eq!(objects(), before);
    assert_eq!(
        p.query("SELECT count(*) FROM schema_migrations WHERE version = 13"),
        [Some("0".into())]
    );
    p.exec("INSERT INTO schema_migrations VALUES (13, now())");
    // A schema that does not exist.
    let missing = format!("{schema}_missing");
    p.set_env("OXID_DATABASE_SCHEMA", &missing);
    let t = p.fails(&["plan"]);
    assert!(t.contains("oxid init"), "{t}");
    assert_eq!(
        sql(
            url,
            None,
            &format!("SELECT to_regnamespace('{missing}') IS NULL")
        )
        .unwrap(),
        [Some("t".into())]
    );
}
