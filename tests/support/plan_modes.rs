//! The harness of the planning-mode tests (import blocks, checks, `-refresh-only`, `-replace`,
//! `-exclude`; design 0007): a project run through the CLI on SQLite or, with
//! `OXID_TEST_PG_URL`, in its own PostgreSQL schema. Included with `#[path]`.

#![allow(dead_code)]

use std::path::Path;
use std::process::{Command, Output, Stdio};

/// Where the state lives: the test's SQLite file, or its own PostgreSQL schema.
pub enum Db {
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

    /// The PostgreSQL twin, or `None` (skipped) without `OXID_TEST_PG_URL`.
    #[cfg(feature = "postgres")]
    pub fn pg() -> Option<Db> {
        let url = match std::env::var("OXID_TEST_PG_URL") {
            Ok(url) => url,
            Err(_) => {
                let ci = std::env::var("CI").is_ok_and(|v| !v.is_empty() && v != "false");
                assert!(!ci, "OXID_TEST_PG_URL unset under CI");
                eprintln!("skipped: OXID_TEST_PG_URL unset");
                return None;
            }
        };
        let schema = format!("oxid_t_{}", uuid::Uuid::new_v4().simple());
        Some(Db::Pg { url, schema })
    }
}

#[cfg(feature = "postgres")]
impl Drop for Db {
    fn drop(&mut self) {
        if let Db::Pg { url, schema } = self {
            let (url, schema) = (url.clone(), schema.clone());
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                if let Ok(pool) = sqlx::PgPool::connect(&url).await {
                    // With the `<schema>_redacted` schema of `oxid query`'s views.
                    for s in [format!("{schema}_redacted"), schema] {
                        let _ = sqlx::query(&format!("DROP SCHEMA IF EXISTS {s} CASCADE"))
                            .execute(&pool)
                            .await;
                    }
                }
            });
        }
    }
}

/// A SQLite test and its PostgreSQL twin.
#[macro_export]
macro_rules! both {
    ($scenario:ident, $sqlite:ident, $postgres:ident) => {
        #[test]
        fn $sqlite() {
            $scenario(&Db::Sqlite);
        }

        #[cfg(feature = "postgres")]
        #[test]
        fn $postgres() {
            if let Some(db) = Db::pg() {
                $scenario(&db);
            }
        }
    };
}

pub struct Project {
    dir: tempfile::TempDir,
    env: Vec<(&'static str, String)>,
}

impl Project {
    /// A project with `main.tf` = `config`, initialized.
    pub fn new(db: &Db, config: &str) -> Project {
        Project::with_files(db, &[("main.tf", config)])
    }

    /// A project with these files (`name`, content), initialized.
    pub fn with_files(db: &Db, files: &[(&str, &str)]) -> Project {
        let dir = tempfile::tempdir().unwrap();
        let p = Project { dir, env: db.env() };
        for (name, content) in files {
            p.write_file(name, content);
        }
        ok(p.run(&["init"]));
        p
    }

    pub fn path(&self) -> &Path {
        self.dir.path()
    }

    /// Replace `main.tf`.
    pub fn write(&self, config: &str) {
        self.write_file("main.tf", config);
    }

    pub fn write_file(&self, name: &str, content: &str) {
        let path = self.path().join(name);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(path, content).unwrap();
    }

    pub fn cmd(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
        cmd.current_dir(self.path())
            .args(["-c", ".", "-w", ".oxid"])
            .args(args)
            .env("NO_COLOR", "1")
            .env_remove("OXID_DATABASE_URL")
            .env_remove("OXID_DATABASE_SCHEMA")
            .env_remove("OXID_TEST_FAULT")
            .env_remove("CLAUDECODE")
            .env_remove("AI_AGENT")
            .envs(self.env.iter().map(|(k, v)| (*k, v.as_str())))
            .stdin(Stdio::null());
        cmd
    }

    pub fn run(&self, args: &[&str]) -> Output {
        self.cmd(args).output().unwrap()
    }

    pub fn apply(&self) -> String {
        ok(self.run(&["apply", "-auto-approve"]))
    }

    /// `plan -detailed-exitcode`'s text and exit code.
    pub fn plan_code(&self, args: &[&str]) -> (String, i32) {
        let o = self.run(&[&["plan", "-detailed-exitcode"], args].concat());
        (text(&o), o.status.code().unwrap_or(-1))
    }

    /// The plan as JSON (`plan --json`).
    pub fn plan_json(&self, args: &[&str]) -> serde_json::Value {
        let o = self.run(&[&["plan", "--json"], args].concat());
        let out = String::from_utf8_lossy(&o.stdout).to_string();
        assert!(o.status.success(), "plan --json failed:\n{}", text(&o));
        serde_json::from_str(&out).unwrap_or_else(|e| panic!("{e}: {out}"))
    }

    /// The first column of each row of `sql` (text), read from the database directly.
    pub fn query(&self, sql: &str) -> Vec<String> {
        let schema = self.env.iter().find(|(k, _)| *k == "OXID_DATABASE_SCHEMA");
        match schema {
            None => {
                let conn = rusqlite::Connection::open(self.path().join(".oxid/oxid.db")).unwrap();
                let mut stmt = conn.prepare(sql).unwrap();
                let rows = stmt.query_map([], |r| r.get::<_, String>(0)).unwrap();
                rows.map(Result::unwrap).collect()
            }
            #[cfg(feature = "postgres")]
            Some((_, schema)) => {
                let url = &self
                    .env
                    .iter()
                    .find(|(k, _)| *k == "OXID_DATABASE_URL")
                    .unwrap()
                    .1;
                let sql = format!("SELECT t.c::text FROM ({sql}) AS t(c)");
                let (url, schema) = (url.clone(), schema.clone());
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(async move {
                        use sqlx::Connection;
                        let mut c = sqlx::PgConnection::connect(&url).await.unwrap();
                        sqlx::query(&format!("SET search_path TO {schema}"))
                            .execute(&mut c)
                            .await
                            .unwrap();
                        sqlx::query_scalar(&sql).fetch_all(&mut c).await.unwrap()
                    })
            }
            #[cfg(not(feature = "postgres"))]
            Some(_) => unreachable!(),
        }
    }

    /// The stored resource addresses, sorted.
    pub fn addresses(&self) -> Vec<String> {
        let mut all = self.query("SELECT address FROM resources");
        all.sort();
        all
    }

    /// `address action` of each history row, sorted.
    pub fn history(&self) -> Vec<String> {
        let mut all = self.query("SELECT address || ' ' || action FROM resource_history");
        all.sort();
        all
    }

    /// The stored attribute `attr` of `address`.
    pub fn attr(&self, address: &str, attr: &str) -> serde_json::Value {
        let rows = self.query(&format!(
            "SELECT attributes_json FROM resources WHERE address = '{address}'"
        ));
        let row = rows.first().unwrap_or_else(|| panic!("no row {address}"));
        serde_json::from_str::<serde_json::Value>(row).unwrap()[attr].clone()
    }
}

pub fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

#[track_caller]
pub fn ok(o: Output) -> String {
    let t = text(&o);
    assert!(o.status.success(), "command failed ({}):\n{t}", o.status);
    t
}

#[track_caller]
pub fn fails(o: Output) -> String {
    let t = text(&o);
    assert!(!o.status.success(), "command succeeded:\n{t}");
    t
}
