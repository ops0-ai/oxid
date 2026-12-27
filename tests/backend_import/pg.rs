//! The pg reader against the local PostgreSQL (design 0008, 5.2.6): tofu's
//! `<schema_name>.states` table in a schema of the test's own, `PG_CONN_STR`, workspaces by
//! `name`; oxid's own state on SQLite.

#[cfg(feature = "postgres")]
use crate::harness::*;

#[cfg(feature = "postgres")]
#[test]
fn pg_backend_with_pg_conn_str_and_workspaces() {
    let Some(url) = crate::common::pg_url() else {
        return;
    };
    let root = tempfile::tempdir().unwrap();
    let schema = format!("tfstate_{}", uuid::Uuid::new_v4().simple());
    // tofu's table, as its pg backend creates it.
    let (default, stage) = (
        tfstate(root.path(), &["a"], "default"),
        tfstate(root.path(), &["a"], "stage"),
    );
    let quote = |s: &str| s.replace('\'', "''");
    pg_exec(
        &url,
        &[
            format!("CREATE SCHEMA \"{schema}\""),
            format!("CREATE TABLE \"{schema}\".states (id bigserial primary key, name text UNIQUE, data text)"),
            format!(
                "INSERT INTO \"{schema}\".states (name, data) VALUES ('default', '{}'), ('stage', '{}')",
                quote(&default),
                quote(&stage)
            ),
        ],
    );
    let tf = format!(
        "terraform {{\n  backend \"pg\" {{\n    schema_name = \"{schema}\"\n  }}\n}}\n{}",
        config(&["a"])
    );
    let (dir, state) = project(root.path(), "app", &tf);
    // OpenTofu's pg backend requires TLS unless the connection string says otherwise.
    let sep = if url.contains('?') { '&' } else { '?' };
    let url = format!("{url}{sep}sslmode=disable");
    // The password in the URL (user:password@host), whatever the database uses.
    let (head, rest) = url.split_once("://").expect("a postgres URL");
    let (userinfo, host) = rest.split_once('@').expect("credentials in the URL");
    let (user, password) = userinfo.split_once(':').expect("a password in the URL");
    let env = [("PG_CONN_STR", url.as_str())];
    let t = ok(oxid(&dir, &state, &["init"], &env));
    assert!(t.contains("Imported 1"), "{t}");
    assert!(
        !t.contains(&format!("{user}:{password}@")),
        "no credentials in the output:\n{t}"
    );
    mirror_flow(&dir, &state, &env, || {
        let bumped = quote(&bumped(&default));
        pg_exec(
            &url,
            &[format!(
                "UPDATE \"{schema}\".states SET data = '{bumped}' WHERE name = 'default'"
            )],
        );
    });
    no_changes(&dir, &state, &env);
    let stage_env = [("PG_CONN_STR", url.as_str()), ("TF_WORKSPACE", "stage")];
    let t = ok(oxid(&dir, &state, &["init"], &stage_env));
    assert!(t.contains("Imported 1") && t.contains("name=stage"), "{t}");
    no_changes(&dir, &state, &stage_env);
    // A wrong password: refused naming the backend; nothing created.
    let bad = format!("{head}://{user}:wrong-{password}@{host}");
    let (dir2, state2) = project(root.path(), "app2", &tf);
    let t = fails(oxid(
        &dir2,
        &state2,
        &["init"],
        &[("PG_CONN_STR", bad.as_str())],
    ));
    assert!(t.contains("backend \"pg\""), "{t}");
    assert!(!t.contains("wrong"), "no password in the error:\n{t}");
    assert!(!state2.join("oxid.db").exists());
    pg_exec(&url, &[format!("DROP SCHEMA \"{schema}\" CASCADE")]);
}
