//! Root directories driven through the real `oxid` binary, each on a database of its own
//! (SQLite, or a PostgreSQL schema dropped with it), and an http backend stub OpenTofu writes
//! too. A test file includes it with `#[path = "common/roots.rs"] mod roots;`, next to
//! `mod common;`, `#[path = "backend_import/harness.rs"] mod harness;` and
//! `#[path = "common/project.rs"] mod project;`.
#![allow(dead_code)]

use crate::harness::{oxid_stdin, text, Stub};
use crate::project::Db;
use std::path::{Path, PathBuf};
use std::process::Output;
use std::sync::{Arc, Mutex};

/// Which databases to run on: SQLite, and PostgreSQL (`true`) with `OXID_TEST_PG_URL`.
pub fn dbs() -> Vec<bool> {
    let mut dbs = vec![false];
    if crate::common::pg_url().is_some() {
        dbs.push(true);
    }
    dbs
}

/// A root configuration directory, its state directory and its commands' environment, with a
/// database of its own (a SQLite file, or a PostgreSQL schema dropped with it).
pub struct Root {
    pub dir: PathBuf,
    pub state: PathBuf,
    pub env: Vec<(String, String)>,
    pub db: Db,
}

impl Root {
    pub fn new(base: &Path, name: &str, tf: &str, pg: bool) -> Root {
        let dir = base.join(name);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("main.tf"), tf).unwrap();
        let db = match pg {
            true => Db::pg().expect("OXID_TEST_PG_URL"),
            false => Db::Sqlite,
        };
        let env = (db.env().into_iter())
            .map(|(k, v)| (k.to_string(), v))
            .collect();
        Root {
            state: dir.join(".oxid"),
            dir,
            env,
            db,
        }
    }

    pub fn is_pg(&self) -> bool {
        self.db.is_pg()
    }

    /// This root, with its state in `other`'s database (one SQLite file, or the same schema).
    pub fn sharing(mut self, other: &Root) -> Root {
        self.state = other.state.clone();
        self.env = other.env.clone();
        self
    }

    /// `plan -detailed-exitcode` exits 0.
    #[track_caller]
    pub fn no_changes(&self) {
        let o = self.run(&["plan", "-detailed-exitcode"], &[]);
        assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    }

    pub fn set(&mut self, k: &str, v: &str) {
        self.env.retain(|(n, _)| n != k);
        self.env.push((k.into(), v.into()));
    }

    pub fn write(&self, name: &str, text: &str) {
        std::fs::write(self.dir.join(name), text).unwrap();
    }

    pub fn read(&self, name: &str) -> String {
        std::fs::read_to_string(self.dir.join(name)).unwrap()
    }

    pub fn run_in(&self, args: &[&str], extra: &[(&str, &str)], stdin: Option<&str>) -> Output {
        let mut env: Vec<(&str, &str)> = (self.env.iter())
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        env.extend_from_slice(extra);
        oxid_stdin(&self.dir, &self.state, args, &env, stdin)
    }

    pub fn run(&self, args: &[&str], extra: &[(&str, &str)]) -> Output {
        self.run_in(args, extra, None)
    }

    #[track_caller]
    pub fn ok(&self, args: &[&str]) -> String {
        crate::harness::ok(self.run(args, &[]))
    }

    #[track_caller]
    pub fn fails(&self, args: &[&str]) -> String {
        crate::harness::fails(self.run(args, &[]))
    }

    /// Standard output of a command that must succeed.
    #[track_caller]
    pub fn stdout(&self, args: &[&str]) -> String {
        let o = self.run(args, &[]);
        assert!(o.status.success(), "{}", text(&o));
        String::from_utf8(o.stdout).unwrap()
    }

    /// The first column of each row of `sql`, as text, read from the database directly (on
    /// PostgreSQL `oxid query` needs a query role).
    pub fn query(&self, sql: &str) -> Vec<String> {
        let get = |k: &str| {
            self.env
                .iter()
                .find(|(n, _)| n == k)
                .map(|(_, v)| v.clone())
        };
        let rows = match (get("OXID_DATABASE_URL"), get("OXID_DATABASE_SCHEMA")) {
            (Some(url), Some(schema)) => crate::project::pg_run(&url, Some(&schema), sql).unwrap(),
            _ => {
                let c = rusqlite::Connection::open(self.state.join("oxid.db")).unwrap();
                let mut stmt = c.prepare(sql).unwrap();
                let rows = stmt
                    .query_map([], |r| r.get::<_, Option<String>>(0))
                    .unwrap();
                rows.map(Result::unwrap).collect()
            }
        };
        rows.into_iter().map(Option::unwrap_or_default).collect()
    }

    /// The operation of the newest state-writing run of workspace `ws`: its class (design
    /// 0009, 4.1).
    #[track_caller]
    pub fn last_write(&self, ws: &str) -> String {
        let sql = format!(
            "SELECT r.operation FROM runs r JOIN workspaces w ON w.id = r.workspace_id WHERE \
             w.name = '{ws}' AND r.status = 'succeeded' AND r.operation NOT IN ('plan', \
             'workspace pin', 'workspace unpin', 'state export', 'state pending clear', \
             'encryption disable') ORDER BY r.started_at DESC LIMIT 1"
        );
        (self.query(&sql).into_iter().next()).unwrap_or_else(|| "(none)".into())
    }

    /// The addresses in workspace `ws`.
    pub fn addresses(&self, ws: &str) -> Vec<String> {
        self.query(&format!(
            "SELECT r.address FROM resources r JOIN workspaces w ON w.id = r.workspace_id \
             WHERE w.name = '{ws}' ORDER BY r.address"
        ))
    }

    /// Run `sql` on the database directly (a record crafted as an older runner leaves it).
    pub fn exec(&self, sql: &str) {
        let get = |k: &str| {
            self.env
                .iter()
                .find(|(n, _)| n == k)
                .map(|(_, v)| v.clone())
        };
        match (get("OXID_DATABASE_URL"), get("OXID_DATABASE_SCHEMA")) {
            (Some(url), Some(schema)) => {
                crate::project::pg_run(&url, Some(&schema), sql).unwrap();
            }
            _ => {
                let c = rusqlite::Connection::open(self.state.join("oxid.db")).unwrap();
                c.execute_batch(sql).unwrap();
            }
        }
    }
}

/// An http backend holding one state at `/state`: GET reads it, POST writes it (as OpenTofu's
/// http backend does, without locking).
pub struct Store {
    pub stub: Stub,
    pub object: Arc<Mutex<Option<String>>>,
    /// Set: requests are accepted and never answered.
    pub hang: Arc<std::sync::atomic::AtomicBool>,
}

impl Store {
    pub fn new(initial: Option<String>) -> Store {
        let object = Arc::new(Mutex::new(initial));
        let hang = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (served, hung) = (Arc::clone(&object), Arc::clone(&hang));
        let stub = Stub::start(move |r| {
            if hung.load(std::sync::atomic::Ordering::SeqCst) {
                std::thread::sleep(std::time::Duration::from_secs(600));
            }
            let mut o = served.lock().unwrap();
            match (r.method.as_str(), o.clone()) {
                ("GET", Some(s)) => (200, "application/json", s),
                ("GET", None) => (404, "text/plain", String::new()),
                ("POST", _) => {
                    *o = Some(r.body.clone());
                    (200, "text/plain", String::new())
                }
                _ => (405, "text/plain", String::new()),
            }
        });
        Store { stub, object, hang }
    }

    /// The configuration's backend block naming this store (at `path`).
    pub fn backend_at(&self, path: &str) -> String {
        format!(
            "terraform {{\n  backend \"http\" {{\n    address = \"{}/{path}\"\n  }}\n}}\n",
            self.stub.url()
        )
    }

    pub fn backend(&self) -> String {
        self.backend_at("state")
    }

    pub fn get(&self) -> String {
        self.object.lock().unwrap().clone().expect("a state")
    }

    pub fn set(&self, state: &str) {
        *self.object.lock().unwrap() = Some(state.to_string());
    }

    pub fn requests(&self) -> usize {
        self.stub.requests().len()
    }
}

pub const AWS: [(&str, &str); 6] = [
    ("AWS_ACCESS_KEY_ID", "AKIABASE"),
    ("AWS_SECRET_ACCESS_KEY", "base"),
    ("AWS_REGION", "eu-central-1"),
    ("AWS_EC2_METADATA_DISABLED", "true"),
    ("AWS_CONFIG_FILE", "/dev/null"),
    ("AWS_SHARED_CREDENTIALS_FILE", "/dev/null"),
];

/// An s3 stub serving `state` at `/<bucket>/app.tfstate` for every bucket in `buckets`.
pub fn s3(state: String, buckets: &'static [&'static str]) -> Stub {
    Stub::start(move |r| {
        let found = (buckets.iter()).any(|b| r.path.starts_with(&format!("/{b}/app.tfstate")));
        match (r.method.as_str(), found) {
            ("GET", true) => (200, "application/json", state.clone()),
            ("GET", false) => (
                404,
                "application/xml",
                "<Error><Code>NoSuchKey</Code></Error>".into(),
            ),
            _ => (
                403,
                "application/xml",
                "<Error><Code>AccessDenied</Code></Error>".into(),
            ),
        }
    })
}
