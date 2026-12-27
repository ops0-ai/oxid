//! A project directory driven through the real `oxid` binary, on SQLite or on its own
//! PostgreSQL schema (dropped at the end). A test file includes it with
//! `#[path = "common/project.rs"] mod project;` next to `mod common;`.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

/// Where the state lives: the project's SQLite file, or its own PostgreSQL schema.
pub enum Db {
    Sqlite,
    Pg { url: String, schema: String },
}

impl Db {
    /// A new PostgreSQL schema name on `OXID_TEST_PG_URL` (prefixed `OXID_TEST_PG_SCHEMA_PREFIX`,
    /// default `oxid_x_`, so a shared server's schemas can be told apart); `None` (skipped)
    /// without it.
    pub fn pg() -> Option<Db> {
        let url = super::common::pg_url()?;
        let prefix = std::env::var("OXID_TEST_PG_SCHEMA_PREFIX").unwrap_or("oxid_x_".into());
        let schema = format!("{prefix}{}", uuid::Uuid::new_v4().simple());
        Some(Db::Pg { url, schema })
    }

    pub fn env(&self) -> Vec<(&'static str, String)> {
        match self {
            Db::Sqlite => Vec::new(),
            Db::Pg { url, schema } => vec![
                ("OXID_DATABASE_URL", url.clone()),
                ("OXID_DATABASE_SCHEMA", schema.clone()),
            ],
        }
    }

    pub fn is_pg(&self) -> bool {
        matches!(self, Db::Pg { .. })
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        if let Db::Pg { url, schema } = self {
            // With the `<schema>_redacted` schema of `oxid query`'s views.
            let sql = format!(
                "DROP SCHEMA IF EXISTS {schema}_redacted CASCADE; DROP SCHEMA IF EXISTS {schema} CASCADE"
            );
            let _ = pg_run(url, None, &sql);
        }
    }
}

/// Run `sql` on PostgreSQL (with `search_path` set to `schema`), returning the first column
/// of each row as text.
pub fn pg_run(url: &str, schema: Option<&str>, sql: &str) -> Result<Vec<Option<String>>, String> {
    let (url, schema, sql) = (url.to_string(), schema.map(str::to_string), sql.to_string());
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async move {
            use sqlx::{Connection, Row};
            let mut c = sqlx::PgConnection::connect(&url)
                .await
                .map_err(|e| e.to_string())?;
            if let Some(schema) = schema {
                sqlx::query(&format!("SET search_path TO {schema}"))
                    .execute(&mut c)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            let rows = sqlx::raw_sql(&sql)
                .fetch_all(&mut c)
                .await
                .map_err(|e| e.to_string())?;
            Ok(rows
                .iter()
                .map(|r| r.try_get_unchecked::<Option<String>, _>(0).ok().flatten())
                .collect())
        })
}

pub struct Project {
    pub dir: tempfile::TempDir,
    pub env: Vec<(String, String)>,
}

impl Project {
    /// A directory holding `main.tf`, not yet initialized.
    pub fn new(db: &Db, config: &str) -> Project {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("main.tf"), config).unwrap();
        let env = db
            .env()
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect();
        Project { dir, env }
    }

    pub fn path(&self) -> &Path {
        self.dir.path()
    }

    pub fn join(&self, name: &str) -> PathBuf {
        self.path().join(name)
    }

    pub fn write(&self, name: &str, text: &str) {
        std::fs::write(self.join(name), text).unwrap();
    }

    /// Set (or override) a variable for every later command.
    pub fn set_env(&mut self, k: &str, v: &str) {
        self.env.retain(|(n, _)| n != k);
        self.env.push((k.to_string(), v.to_string()));
    }

    pub fn unset_env(&mut self, k: &str) {
        self.env.retain(|(n, _)| n != k);
    }

    pub fn cmd(&self, args: &[&str], env: &[(&str, &str)]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
        cmd.current_dir(self.path())
            .args(["-c", ".", "-w", ".oxid"])
            .args(args)
            .env("NO_COLOR", "1")
            .env("OXID_AGENT_DETECT", "0")
            .env("TF_PLUGIN_CACHE_DIR", plugin_cache())
            .stdin(Stdio::null());
        for k in [
            "OXID_DATABASE_URL",
            "OXID_DATABASE_SCHEMA",
            "OXID_TEST_FAULT",
            "OXID_WORKSPACE",
            "TF_WORKSPACE",
            "CLAUDECODE",
            "AI_AGENT",
            "OXID_AGENT_ID",
            "OXID_STATE_ENCRYPTION_KEY",
            "OXID_STATE_PASSPHRASE",
            "OXID_STATE_OLD_PASSPHRASE",
            "OXID_STATE_ENCRYPTION",
            "OXID_STATE_ENCRYPTION_MODE",
            "TF_ENCRYPTION",
            "TF_LOG",
            "TF_LOG_PATH",
        ] {
            cmd.env_remove(k);
        }
        cmd.envs(self.env.iter().map(|(k, v)| (k.as_str(), v.as_str())));
        for (k, v) in env {
            cmd.env(k, v);
        }
        cmd
    }

    pub fn run(&self, args: &[&str], env: &[(&str, &str)]) -> Output {
        self.cmd(args, env).output().unwrap()
    }

    #[track_caller]
    pub fn ok(&self, args: &[&str]) -> String {
        ok(self.run(args, &[]))
    }

    /// Standard output of a command that must succeed.
    #[track_caller]
    pub fn stdout(&self, args: &[&str]) -> String {
        let o = self.run(args, &[]);
        let all = text(&o);
        assert!(o.status.success(), "command failed ({}):\n{all}", o.status);
        String::from_utf8_lossy(&o.stdout).into_owned()
    }

    #[track_caller]
    pub fn fails(&self, args: &[&str]) -> String {
        fails(self.run(args, &[]))
    }

    /// The first column of each row of `sql`, as text, read from the database directly.
    pub fn query(&self, sql: &str) -> Vec<Option<String>> {
        let get = |k: &str| {
            self.env
                .iter()
                .find(|(n, _)| n == k)
                .map(|(_, v)| v.clone())
        };
        match (get("OXID_DATABASE_URL"), get("OXID_DATABASE_SCHEMA")) {
            (Some(url), Some(schema)) => pg_run(&url, Some(&schema), sql).unwrap(),
            _ => {
                let conn = rusqlite::Connection::open(self.join(".oxid/oxid.db")).unwrap();
                let mut stmt = conn.prepare(sql).unwrap();
                let rows = stmt
                    .query_map([], |r| {
                        Ok(match r.get_ref(0)? {
                            rusqlite::types::ValueRef::Null => None,
                            rusqlite::types::ValueRef::Integer(i) => Some(i.to_string()),
                            rusqlite::types::ValueRef::Real(f) => Some(f.to_string()),
                            rusqlite::types::ValueRef::Text(t)
                            | rusqlite::types::ValueRef::Blob(t) => {
                                Some(String::from_utf8_lossy(t).into_owned())
                            }
                        })
                    })
                    .unwrap();
                rows.map(Result::unwrap).collect()
            }
        }
    }

    /// Run a statement that changes the database directly (a tamper or a setup step).
    pub fn exec(&self, sql: &str) {
        let get = |k: &str| {
            self.env
                .iter()
                .find(|(n, _)| n == k)
                .map(|(_, v)| v.clone())
        };
        match (get("OXID_DATABASE_URL"), get("OXID_DATABASE_SCHEMA")) {
            (Some(url), Some(schema)) => {
                pg_run(&url, Some(&schema), sql).unwrap();
            }
            _ => {
                let conn = rusqlite::Connection::open(self.join(".oxid/oxid.db")).unwrap();
                conn.execute_batch(sql).unwrap();
            }
        }
    }
}

/// One provider cache for every test process (downloads once).
pub fn plugin_cache() -> PathBuf {
    let dir = std::env::temp_dir().join("oxid-test-plugin-cache");
    std::fs::create_dir_all(&dir).unwrap();
    dir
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

/// The `tofu` binary (`OXID_TEST_TOFU`, else on PATH, else Homebrew's), or `None` (skipped;
/// a failure under CI, see `common::skip`). The includer also has `mod common;`.
pub fn tofu() -> Option<PathBuf> {
    let path = std::env::var_os("PATH").unwrap_or_default();
    let name = format!("tofu{}", std::env::consts::EXE_SUFFIX);
    let candidates = std::env::var_os("OXID_TEST_TOFU")
        .map(PathBuf::from)
        .into_iter()
        .chain(std::env::split_paths(&path).map(|d| d.join(&name)))
        .chain([PathBuf::from("/opt/homebrew/bin/tofu")]);
    let found = candidates.into_iter().find(|p| p.is_file());
    if found.is_none() {
        crate::common::skip("tofu not found (OXID_TEST_TOFU, PATH)");
    }
    found
}

/// Run `tofu` in `dir` with `args`.
pub fn run_tofu(tofu: &Path, dir: &Path, args: &[&str]) -> Output {
    Command::new(tofu)
        .current_dir(dir)
        .args(args)
        .env("TF_IN_AUTOMATION", "1")
        .env("CHECKPOINT_DISABLE", "1")
        .env("NO_COLOR", "1")
        .env_remove("TF_WORKSPACE")
        .env_remove("TF_ENCRYPTION")
        .stdin(Stdio::null())
        .output()
        .unwrap()
}
