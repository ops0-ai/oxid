//! Safe concurrency end to end (design 0008, section 21): the oxid binary, `terraform_data`
//! (built in, no provider download), real git repositories in temp directories, one shared
//! state per test on SQLite and, with `OXID_TEST_PG_URL`, in its own PostgreSQL schema. Deletes
//! are made by removing resource blocks.

mod common;

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

// ─── Harness ───

/// Where the state lives: a SQLite file in the test's state directory, or a PostgreSQL schema.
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

    #[cfg(feature = "postgres")]
    fn pg() -> Option<Db> {
        let url = common::pg_url()?;
        let schema = format!("oxid_sc_{}", uuid::Uuid::new_v4().simple());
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

/// A test's temp root: the repositories and the shared state directory live inside it, and git
/// never looks above it.
struct World {
    root: tempfile::TempDir,
    env: Vec<(&'static str, String)>,
}

impl World {
    fn new(db: &Db) -> World {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("state")).unwrap();
        World {
            root,
            env: db.env(),
        }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    fn state(&self) -> PathBuf {
        self.path("state")
    }

    /// A new repository `name` with `main.tf` = `config`, committed.
    fn repo(&self, name: &str, config: &str) -> PathBuf {
        let dir = self.path(name);
        std::fs::create_dir_all(&dir).unwrap();
        git(&dir, &["init", "-q", "-b", "main"]);
        write(&dir, config);
        commit(&dir, "base");
        dir
    }

    /// A clone of `from` named `name` (`args` such as `--depth=1`).
    fn clone(&self, from: &Path, name: &str, args: &[&str]) -> PathBuf {
        let dir = self.path(name);
        let url = format!("file://{}", from.display());
        let mut all = vec!["clone", "-q"];
        all.extend_from_slice(args);
        all.extend_from_slice(&[url.as_str(), dir.to_str().unwrap()]);
        git(self.root.path(), &all);
        dir
    }

    fn cmd(&self, dir: &Path, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
        cmd.current_dir(dir)
            .args(["-c", ".", "-w", self.state().to_str().unwrap()])
            .args(args)
            .env("NO_COLOR", "1")
            .env("GIT_CEILING_DIRECTORIES", self.root.path())
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .stdin(Stdio::null());
        for var in [
            "OXID_DATABASE_URL",
            "OXID_DATABASE_SCHEMA",
            "OXID_WORKSPACE",
            "TF_WORKSPACE",
            "OXID_TEST_FAULT",
            "OXID_TEST_BARRIER",
            "CI",
            "GITHUB_ACTIONS",
            "GITHUB_SHA",
            "GITLAB_CI",
            "CI_COMMIT_SHA",
            "OXID_AGENT_ID",
            "CLAUDECODE",
            "AI_AGENT",
        ] {
            cmd.env_remove(var);
        }
        cmd.env("OXID_AGENT_DETECT", "0");
        for (k, v) in &self.env {
            cmd.env(k, v);
        }
        cmd
    }

    fn run(&self, dir: &Path, args: &[&str]) -> Output {
        self.cmd(dir, args).output().unwrap()
    }

    fn apply(&self, dir: &Path, extra: &[&str]) -> Output {
        self.run(dir, &[&["apply", "-auto-approve"], extra].concat())
    }

    /// Rows of `sql` as JSON objects: through `oxid query` on SQLite, directly on PostgreSQL
    /// (where `oxid query` needs its own role).
    fn query(&self, dir: &Path, sql: &str) -> Vec<serde_json::Value> {
        #[cfg(feature = "postgres")]
        if let Some((_, schema)) = self.env.iter().find(|(k, _)| *k == "OXID_DATABASE_SCHEMA") {
            let url = self.env[0].1.clone();
            let sql = format!("SELECT to_jsonb(t) FROM ({sql}) AS t");
            let schema = schema.clone();
            return tokio::runtime::Builder::new_current_thread()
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
                });
        }
        let o = self.run(dir, &["query", sql, "-f", "json"]);
        let out = String::from_utf8_lossy(&o.stdout).to_string();
        assert!(o.status.success(), "query failed:\n{}", text(&o));
        match out.find('[') {
            Some(start) => serde_json::from_str(out[start..].trim()).unwrap(),
            None => Vec::new(),
        }
    }

    fn addresses(&self, dir: &Path) -> Vec<String> {
        (self
            .query(dir, "SELECT address FROM resources ORDER BY address")
            .iter())
        .map(|r| r["address"].as_str().unwrap().to_string())
        .collect()
    }

    /// The error code of the newest refused run.
    fn refused_code(&self, dir: &Path) -> String {
        let rows = self.query(
            dir,
            "SELECT error_code FROM runs WHERE status = 'refused' ORDER BY started_at DESC LIMIT 1",
        );
        rows.first()
            .and_then(|r| r["error_code"].as_str())
            .unwrap_or_default()
            .to_string()
    }
}

fn git(dir: &Path, args: &[&str]) -> String {
    let o = Command::new("git")
        .current_dir(dir)
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args([
            "-c",
            "commit.gpgsign=false",
            "-c",
            "protocol.file.allow=always",
        ])
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .output()
        .unwrap();
    assert!(o.status.success(), "git {args:?} failed:\n{}", text(&o));
    String::from_utf8_lossy(&o.stdout).trim().to_string()
}

fn write(dir: &Path, config: &str) {
    std::fs::write(dir.join("main.tf"), config).unwrap();
}

fn commit(dir: &Path, message: &str) -> String {
    git(dir, &["add", "-A", "."]);
    git(dir, &["commit", "-q", "--allow-empty", "-m", message]);
    git(dir, &["rev-parse", "HEAD"])
}

/// `commit`, dated a day ago (author and committer), as a team's base commit is older than the
/// runs that follow it.
fn commit_old(dir: &Path, message: &str) {
    let day_ago = (chrono::Utc::now() - chrono::Duration::days(1)).to_rfc3339();
    git(dir, &["add", "-A", "."]);
    let o = Command::new("git")
        .current_dir(dir)
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args(["-c", "commit.gpgsign=false", "commit", "-q", "-m", message])
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_AUTHOR_DATE", &day_ago)
        .env("GIT_COMMITTER_DATE", &day_ago)
        .output()
        .unwrap();
    assert!(o.status.success(), "commit failed:\n{}", text(&o));
}

/// As `base`, its commits made a day before the runs.
fn old_base(w: &World, resources: &[(&str, &str)]) -> PathBuf {
    let main = w.path("main");
    std::fs::create_dir_all(&main).unwrap();
    git(&main, &["init", "-q", "-b", "main"]);
    write(&main, &config(resources));
    commit_old(&main, "base");
    ignore_state(&main);
    commit_old(&main, "ignore");
    ok(w.run(&main, &["init"]));
    ok(w.apply(&main, &[]));
    main
}

/// A boolean column as either backend reads it (SQLite 0/1, PostgreSQL false/true).
fn truthy(v: &serde_json::Value) -> bool {
    v == &serde_json::json!(true) || v == &serde_json::json!(1)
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
    assert!(o.status.success(), "command failed:\n{t}");
    t
}

#[track_caller]
fn fails(o: Output) -> String {
    let t = text(&o);
    assert!(!o.status.success(), "command succeeded:\n{t}");
    t
}

/// `terraform_data` blocks: (name, input).
fn config(resources: &[(&str, &str)]) -> String {
    resources
        .iter()
        .map(|(name, input)| {
            format!("resource \"terraform_data\" \"{name}\" {{\n  input = \"{input}\"\n}}\n")
        })
        .collect()
}

/// `.oxid/` and plan files stay out of the repositories, as users ignore them.
fn ignore_state(dir: &Path) {
    std::fs::write(dir.join(".gitignore"), "*.tfplan\n").unwrap();
}

/// The base repository with `resources`, initialized and applied from main.
fn base(w: &World, resources: &[(&str, &str)]) -> PathBuf {
    let main = w.repo("main", &config(resources));
    ignore_state(&main);
    commit(&main, "ignore");
    ok(w.run(&main, &["init"]));
    ok(w.apply(&main, &[]));
    main
}

/// A clone of main, initialized (the same shared state).
fn checkout(w: &World, main: &Path, name: &str, args: &[&str]) -> PathBuf {
    let dir = w.clone(main, name, args);
    ok(w.run(&dir, &["init"]));
    dir
}

/// Run `oxid apply` in each of `dirs` at once, all planning before any takes its locks.
fn concurrent_applies(w: &World, dirs: &[(&Path, Vec<&str>)]) -> Vec<Output> {
    let barrier = w.path("barrier");
    let children: Vec<_> = dirs
        .iter()
        .map(|(dir, extra)| {
            let args = [
                &["apply", "-auto-approve", "-lock-timeout=120s"],
                &extra[..],
            ]
            .concat();
            w.cmd(dir, &args)
                .env("OXID_TEST_BARRIER", &barrier)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    let ready = || {
        std::fs::read_dir(w.root.path())
            .unwrap()
            .flatten()
            .filter(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with("barrier.ready.")
            })
            .count()
    };
    let started = std::time::Instant::now();
    while ready() < dirs.len() && started.elapsed().as_secs() < 120 {
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    std::fs::write(&barrier, "").unwrap();
    let outputs = children
        .into_iter()
        .map(|c| c.wait_with_output().unwrap())
        .collect();
    let _ = std::fs::remove_file(&barrier);
    for e in std::fs::read_dir(w.root.path()).unwrap().flatten() {
        if e.file_name()
            .to_string_lossy()
            .starts_with("barrier.ready.")
        {
            let _ = std::fs::remove_file(e.path());
        }
    }
    outputs
}

// ─── Scenarios ───

/// Scenario 1: Two branches from one base each add a resource and apply concurrently: both succeed. B,
/// without A's commit, is refused (A's resource kept); B merges A and applies: nothing deleted.
fn branches_add_resources_concurrently(db: &Db) {
    let w = World::new(db);
    let main = base(&w, &[("base", "0")]);
    let a = checkout(&w, &main, "a", &[]);
    let b = checkout(&w, &main, "b", &[]);
    // Each in a file of its own, so B's merge of A has no conflict.
    std::fs::write(a.join("a.tf"), config(&[("from_a", "a")])).unwrap();
    let a_commit = commit(&a, "add a");
    std::fs::write(b.join("b.tf"), config(&[("from_b", "b")])).unwrap();
    commit(&b, "add b");

    for o in concurrent_applies(&w, &[(&a, vec![]), (&b, vec![])]) {
        ok(o);
    }
    let all = [
        "terraform_data.base",
        "terraform_data.from_a",
        "terraform_data.from_b",
    ];
    assert_eq!(w.addresses(&main), all);
    let row = w.query(
        &main,
        "SELECT config_commit, config_dirty, config_run_id FROM resources WHERE address = 'terraform_data.from_a'",
    );
    assert_eq!(row[0]["config_commit"], a_commit.as_str());
    assert!(!truthy(&row[0]["config_dirty"]));
    assert!(row[0]["config_run_id"].is_string());

    // B plans again without A's commit: it would delete from_a.
    let t = fails(w.run(&b, &["plan"]));
    assert!(t.contains("terraform_data.from_a (delete)"), "{t}");
    assert_eq!(w.refused_code(&b), "stale_config");
    let t = fails(w.apply(&b, &[]));
    assert!(t.contains("does not contain"), "{t}");
    assert_eq!(w.refused_code(&b), "stale_config");
    assert_eq!(w.addresses(&main), all);

    // B merges A: nothing to delete, nothing refused.
    git(
        &b,
        &[
            "pull",
            "-q",
            "--no-rebase",
            "--no-edit",
            a.to_str().unwrap(),
            "main",
        ],
    );
    let t = ok(w.apply(&b, &[]));
    assert!(t.contains("0 destroyed") || t.contains("No changes"), "{t}");
    assert_eq!(w.addresses(&main), all);
}
both!(
    branches_add_resources_concurrently,
    branches_add_resources_concurrently_sqlite,
    branches_add_resources_concurrently_postgres
);

/// Scenario 2: A changes an attribute; B (older) would revert it: refused.
fn stale_update_refused(db: &Db) {
    let w = World::new(db);
    let main = base(&w, &[("r", "v1")]);
    let a = checkout(&w, &main, "a", &[]);
    let b = checkout(&w, &main, "b", &[]);
    write(&a, &config(&[("r", "v2")]));
    commit(&a, "v2");
    ok(w.apply(&a, &[]));
    write(&b, &config(&[("r", "v3")]));
    commit(&b, "v3");
    let t = fails(w.apply(&b, &[]));
    assert!(
        t.contains("terraform_data.r (replace)") || t.contains("terraform_data.r (update)"),
        "{t}"
    );
    assert_eq!(w.refused_code(&b), "stale_config");
    let input = w.query(&main, "SELECT attributes_json FROM resources");
    assert!(input[0]["attributes_json"]["input"]
        .to_string()
        .contains("v2"));
}
both!(
    stale_update_refused,
    stale_update_refused_sqlite,
    stale_update_refused_postgres
);

/// Scenario 3: B saves a plan; A applies a change to the same resource; B's saved plan is refused under
/// the lock as `stale_config` (not `plan_stale`).
fn saved_plan_race_refused_under_lock(db: &Db) {
    let w = World::new(db);
    let main = base(&w, &[("r", "v1")]);
    let a = checkout(&w, &main, "a", &[]);
    let b = checkout(&w, &main, "b", &[]);
    write(&b, &config(&[("r", "b")]));
    commit(&b, "b");
    ok(w.run(&b, &["plan", "-out=b.tfplan"]));
    write(&a, &config(&[("r", "a")]));
    commit(&a, "a");
    ok(w.apply(&a, &[]));
    let t = fails(w.run(&b, &["apply", "b.tfplan"]));
    assert!(t.contains("terraform_data.r"), "{t}");
    assert_eq!(w.refused_code(&b), "stale_config");
}
both!(
    saved_plan_race_refused_under_lock,
    saved_plan_race_refused_under_lock_sqlite,
    saved_plan_race_refused_under_lock_postgres
);

/// Scenario 4: The pin: a commit without it is refused; advance mode moves it; a `-target` apply does
/// not; unpin restores the default; `workspace show -json` and `oxid query` show it.
fn workspace_pin(db: &Db) {
    let w = World::new(db);
    let main = base(&w, &[("r", "1")]);
    let first = git(&main, &["rev-parse", "HEAD"]);
    // A side branch the main line does not contain.
    git(&main, &["checkout", "-q", "-b", "side"]);
    write(&main, &config(&[("r", "1"), ("side", "s")]));
    let side = commit(&main, "side");
    git(&main, &["checkout", "-q", "main"]);
    write(&main, &config(&[("r", "1")]));

    ok(w.run(&main, &["workspace", "pin", &side]));
    let t = fails(w.apply(&main, &[]));
    assert!(t.contains("does not contain the pinned commit"), "{t}");
    assert_eq!(w.refused_code(&main), "pin_not_satisfied");
    let shown = ok(w.run(&main, &["workspace", "show", "-json"]));
    assert!(shown.contains(&side), "{shown}");

    // Advance from the main line's commit.
    ok(w.run(&main, &["workspace", "pin", "HEAD", "-advance"]));
    write(&main, &config(&[("r", "2"), ("t", "x")]));
    let second = commit(&main, "second");
    ok(w.apply(&main, &["-target=terraform_data.t"]));
    let pin =
        |w: &World| w.query(&main, "SELECT pin_commit, pin_advance FROM workspaces")[0].clone();
    assert_eq!(
        pin(&w)["pin_commit"],
        first.as_str(),
        "a -target apply does not advance"
    );
    ok(w.apply(&main, &[]));
    assert_eq!(pin(&w)["pin_commit"], second.as_str());
    assert!(truthy(&pin(&w)["pin_advance"]));
    // Uncommitted changes are refused while pinned.
    write(&main, &config(&[("r", "3"), ("t", "x")]));
    fails(w.apply(&main, &[]));
    assert_eq!(w.refused_code(&main), "pin_not_satisfied");

    ok(w.run(&main, &["workspace", "unpin"]));
    assert!(pin(&w)["pin_commit"].is_null());
    ok(w.apply(&main, &[]));
    let runs = w.query(
        &main,
        "SELECT operation FROM runs WHERE operation LIKE 'workspace %' ORDER BY started_at",
    );
    assert_eq!(runs.len(), 3, "{runs:?}");
}
both!(workspace_pin, workspace_pin_sqlite, workspace_pin_postgres);

/// Scenario 5a: Outside a repository nothing is recorded and nothing refused.
fn no_git_records_nothing(db: &Db) {
    let w = World::new(db);
    let dir = w.path("plain");
    std::fs::create_dir_all(&dir).unwrap();
    write(&dir, &config(&[("a", "1"), ("b", "1")]));
    ok(w.run(&dir, &["init"]));
    ok(w.apply(&dir, &[]));
    write(&dir, &config(&[("a", "2")]));
    ok(w.apply(&dir, &[]));
    let rows = w.query(&dir, "SELECT config_commit, config_hash FROM resources");
    assert_eq!(rows.len(), 1);
    assert!(rows[0]["config_commit"].is_null());
    assert!(rows[0]["config_hash"].is_string());
}
both!(
    no_git_records_nothing,
    no_git_records_nothing_sqlite,
    no_git_records_nothing_postgres
);

/// Scenario 5b: A depth-1 clone: the parent commit's writes are contained; an older writer's update is
/// warned and keeps its writer, its delete is refused until the history is fetched.
fn shallow_clone(db: &Db) {
    let w = World::new(db);
    let main = base(&w, &[("old", "1"), ("new", "1")]);
    let c1 = git(&main, &["rev-parse", "HEAD"]);
    write(&main, &config(&[("old", "1"), ("new", "2")]));
    commit(&main, "c2");
    ok(w.apply(&main, &[]));
    // c3: changes both, so `new` (written by c2, the parent) and `old` (written by c1). Made a
    // second after the writes, as a later commit is (a commit of the same second is refused).
    std::thread::sleep(std::time::Duration::from_millis(1100));
    write(&main, &config(&[("old", "2"), ("new", "3")]));
    commit(&main, "c3");
    let shallow = checkout(&w, &main, "shallow", &["--depth=1"]);
    let t = ok(w.apply(&shallow, &[]));
    assert!(t.contains("cannot be checked"), "{t}");
    let old = w.query(
        &main,
        "SELECT config_commit FROM resources WHERE address = 'terraform_data.old'",
    );
    assert_eq!(
        old[0]["config_commit"],
        c1.as_str(),
        "the unchecked update keeps its writer"
    );

    // c4 removes `old`: a delete over a writer the clone cannot check.
    write(&main, &config(&[("new", "3")]));
    commit(&main, "c4");
    git(&shallow, &["fetch", "-q", "--depth=1", "origin", "main"]);
    git(&shallow, &["reset", "-q", "--hard", "FETCH_HEAD"]);
    let t = fails(w.apply(&shallow, &[]));
    assert_eq!(w.refused_code(&shallow), "stale_config");
    // Both fixes, not only GitHub Actions' setting.
    assert!(
        t.contains("rebase the branch onto the main line") && t.contains("git fetch --unshallow"),
        "{t}"
    );
    git(&shallow, &["fetch", "-q", "--unshallow"]);
    ok(w.apply(&shallow, &[]));
    assert_eq!(w.addresses(&main), ["terraform_data.new"]);
}
both!(shallow_clone, shallow_clone_sqlite, shallow_clone_postgres);

/// Scenario 6: Eight concurrent applies of disjoint resources: all succeed, no lost rows, eight runs and
/// eight history rows, each joined to its run.
fn eight_concurrent_applies(db: &Db) {
    let w = World::new(db);
    let names: Vec<String> = (0..8).map(|i| format!("r{i}")).collect();
    let resources: Vec<(&str, &str)> = names.iter().map(|n| (n.as_str(), "x")).collect();
    // An empty base applied first, so the workspace exists; then all eight in one commit.
    let main = base(&w, &[]);
    write(&main, &config(&resources));
    commit(&main, "eight");
    let targets: Vec<String> = names
        .iter()
        .map(|n| format!("-target=terraform_data.{n}"))
        .collect();
    let jobs: Vec<(&Path, Vec<&str>)> = targets
        .iter()
        .map(|t| (main.as_path(), vec![t.as_str()]))
        .collect();
    for o in concurrent_applies(&w, &jobs) {
        ok(o);
    }
    assert_eq!(w.addresses(&main).len(), 8);
    let runs = w.query(
        &main,
        "SELECT COUNT(*) AS n FROM runs WHERE operation = 'apply' AND status = 'succeeded' AND resources_succeeded = 1",
    );
    assert_eq!(runs[0]["n"], 8);
    let joined = w.query(
        &main,
        "SELECT COUNT(DISTINCT h.run_id) AS n FROM resource_history h JOIN runs r ON r.id = h.run_id \
         JOIN resources x ON x.address = h.address AND x.config_run_id = r.id WHERE h.action = 'create'",
    );
    assert_eq!(joined[0]["n"], 8);
}
both!(
    eight_concurrent_applies,
    eight_concurrent_applies_sqlite,
    eight_concurrent_applies_postgres
);

/// Scenario 7: `-allow-stale` applies what was refused, recorded in the run; 9. the address deleted that
/// way is then not re-created by an older branch.
fn allow_stale_then_recreate(db: &Db) {
    let w = World::new(db);
    let main = base(&w, &[("keep", "1"), ("gone", "1")]);
    let a = checkout(&w, &main, "a", &[]);
    let b = checkout(&w, &main, "b", &[]);
    // A rewrites `gone`; B (older, without A) removes it.
    write(&a, &config(&[("keep", "1"), ("gone", "2")]));
    commit(&a, "a");
    ok(w.apply(&a, &[]));
    write(&b, &config(&[("keep", "1")]));
    commit(&b, "b");
    fails(w.apply(&b, &[]));
    let t = ok(w.apply(&b, &["-allow-stale"]));
    assert!(t.contains("-allow-stale"), "{t}");
    assert_eq!(w.addresses(&main), ["terraform_data.keep"]);
    let run = w.query(
        &main,
        "SELECT allow_stale, provenance_json FROM runs WHERE operation = 'apply' AND status = 'succeeded' ORDER BY started_at DESC LIMIT 1",
    );
    assert!(truthy(&run[0]["allow_stale"]));
    assert_eq!(
        run[0]["provenance_json"]["stale_overridden"],
        serde_json::json!(["terraform_data.gone"])
    );
    // A, which never saw B's delete, would re-create `gone`: refused.
    let t = fails(w.apply(&a, &[]));
    assert!(t.contains("terraform_data.gone (re-create)"), "{t}");
    assert_eq!(w.refused_code(&a), "stale_config");
}
both!(
    allow_stale_then_recreate,
    allow_stale_then_recreate_sqlite,
    allow_stale_then_recreate_postgres
);

/// Scenario 8: A branch applied, squash-merged and deleted: the main line's next change is allowed.
fn squash_merge_is_contained(db: &Db) {
    let w = World::new(db);
    let main = base(&w, &[("r", "1")]);
    let feat = checkout(&w, &main, "feat", &[]);
    write(&feat, &config(&[("r", "1"), ("x", "f")]));
    commit(&feat, "feature");
    ok(w.apply(&feat, &[]));
    // A squash is made after the branch's apply (a later second).
    std::thread::sleep(std::time::Duration::from_millis(1100));
    git(&main, &["fetch", "-q", feat.to_str().unwrap(), "main:feat"]);
    git(&main, &["merge", "-q", "--squash", "feat"]);
    commit(&main, "squash");
    git(&main, &["branch", "-q", "-D", "feat"]);
    // A fresh clone has no object of the branch's commit.
    let fresh = checkout(&w, &main, "fresh", &[]);
    write(&fresh, &config(&[("r", "1"), ("x", "g")]));
    commit(&fresh, "change x");
    ok(w.apply(&fresh, &[]));
}
both!(
    squash_merge_is_contained,
    squash_merge_is_contained_sqlite,
    squash_merge_is_contained_postgres
);

/// Scenario 10: A writer with uncommitted changes: another checkout at the same commit is refused, its
/// own checkout is not.
fn dirty_writer(db: &Db) {
    let w = World::new(db);
    let main = base(&w, &[("r", "1")]);
    let a = checkout(&w, &main, "a", &[]);
    let b = checkout(&w, &main, "b", &[]);
    write(&a, &config(&[("r", "1"), ("wip", "1")]));
    ok(w.apply(&a, &[]));
    let dirty = w.query(
        &main,
        "SELECT config_dirty FROM resources WHERE address = 'terraform_data.wip'",
    );
    assert!(truthy(&dirty[0]["config_dirty"]));
    fails(w.apply(&b, &[]));
    assert_eq!(w.refused_code(&b), "stale_config");
    write(&a, &config(&[("r", "1"), ("wip", "2")]));
    ok(w.apply(&a, &[]));
}
both!(dirty_writer, dirty_writer_sqlite, dirty_writer_postgres);

/// Scenario 11: A renames a resource with a `moved` block; B (older) would delete the new address.
fn moved_rows_take_the_revision(db: &Db) {
    let w = World::new(db);
    let main = base(&w, &[("old", "1")]);
    let a = checkout(&w, &main, "a", &[]);
    let b = checkout(&w, &main, "b", &[]);
    let moved = format!(
        "{}moved {{\n  from = terraform_data.old\n  to   = terraform_data.new\n}}\n",
        config(&[("new", "1")])
    );
    write(&a, &moved);
    commit(&a, "rename");
    ok(w.apply(&a, &[]));
    write(&b, &config(&[("old", "1"), ("other", "1")]));
    commit(&b, "b");
    let t = fails(w.apply(&b, &[]));
    assert!(t.contains("terraform_data.new (delete)"), "{t}");
    assert_eq!(w.addresses(&main), ["terraform_data.new"]);
}
both!(
    moved_rows_take_the_revision,
    moved_rows_take_the_revision_sqlite,
    moved_rows_take_the_revision_postgres
);

/// The upgrade with the released binary itself, when `OXID_TEST_RELEASE_0_10_0` names it (the
/// suite downloads nothing): state 0.10.0 wrote upgrades (on PostgreSQL by `oxid state migrate`)
/// and keeps working, and 0.10.0 then refuses it as newer.
fn release_0_10_0_round_trip(db: &Db) {
    let Ok(release) = std::env::var("OXID_TEST_RELEASE_0_10_0") else {
        eprintln!(
            "skipped: OXID_TEST_RELEASE_0_10_0 unset (the path of the released 0.10.0 binary)"
        );
        return;
    };
    let w = World::new(db);
    let dir = w.path("upgrade");
    std::fs::create_dir_all(&dir).unwrap();
    write(&dir, &config(&[("kept", "0.10")]));
    let old = |args: &[&str]| released(&w, &release, &dir, args);
    ok(old(&["init"]));
    ok(old(&["apply", "-auto-approve"]));
    // On PostgreSQL a plan runs no DDL: the owner migrates once, as an upgrading user would.
    if matches!(db, Db::Pg { .. }) {
        ok(w.run(&dir, &["state", "migrate"]));
    }
    let o = w.run(&dir, &["plan", "-detailed-exitcode"]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    write(&dir, &config(&[("kept", "0.11"), ("added", "0.11")]));
    ok(w.apply(&dir, &[]));
    assert_eq!(w.addresses(&dir).len(), 2);
    let t = fails(old(&["plan"]));
    assert!(t.contains("newer") || t.contains("schema"), "{t}");
}
/// `args` run by the released binary `bin` in `dir`, as [`World::cmd`] runs this one.
fn released(w: &World, bin: &str, dir: &Path, args: &[&str]) -> Output {
    let cmd = w.cmd(dir, args);
    let mut real = Command::new(bin);
    real.current_dir(dir).args(cmd.get_args());
    for (k, v) in cmd.get_envs() {
        match v {
            Some(v) => real.env(k, v),
            None => real.env_remove(k),
        };
    }
    real.stdin(Stdio::null()).output().unwrap()
}

/// Every row of every table (and SQLite's schema), sorted: what a refused open must leave as
/// it was.
fn dump(w: &World, dir: &Path) -> Vec<String> {
    #[cfg(feature = "postgres")]
    if let Some((_, schema)) = w.env.iter().find(|(k, _)| *k == "OXID_DATABASE_SCHEMA") {
        let tables = w.query(
            dir,
            &format!(
                "SELECT table_name::text AS name FROM information_schema.tables \
                 WHERE table_schema = '{schema}'"
            ),
        );
        let mut rows: Vec<String> = Vec::new();
        for t in tables {
            let t = t["name"].as_str().unwrap().to_string();
            let all = w.query(dir, &format!("SELECT * FROM \"{t}\""));
            rows.extend(all.iter().map(|r| format!("{t}: {r}")));
        }
        rows.sort();
        return rows;
    }
    let path = w.state().join("oxid.db");
    let c =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let mut tables: Vec<String> = (c
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table'"))
    .unwrap()
    .query_map([], |r| r.get(0))
    .unwrap()
    .map(Result::unwrap)
    .collect();
    tables.push("sqlite_master".into());
    let mut rows = Vec::new();
    for t in tables {
        let mut q = c.prepare(&format!("SELECT * FROM \"{t}\"")).unwrap();
        let n = q.column_count();
        let mut all = q.query([]).unwrap();
        while let Some(r) = all.next().unwrap() {
            let values: Vec<String> = (0..n)
                .map(|i| format!("{:?}", r.get::<_, rusqlite::types::Value>(i).unwrap()))
                .collect();
            rows.push(format!("{t}: {}", values.join(" | ")));
        }
    }
    rows.sort();
    rows
}

/// The newest schema version `bin` creates (a fresh SQLite state it initializes).
fn schema_of(bin: &str) -> i64 {
    let w = World::new(&Db::Sqlite);
    let dir = w.path("probe");
    std::fs::create_dir_all(&dir).unwrap();
    write(&dir, &config(&[("probe", "x")]));
    ok(released(&w, bin, &dir, &["init"]));
    let path = w.state().join("oxid.db");
    let c =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    c.query_row("SELECT MAX(version) FROM schema_migrations", [], |r| {
        r.get(0)
    })
    .unwrap()
}

/// The downgrade (#46): state this build wrote, opened by the previous release (`OXID_PREV_BIN`).
/// When this build's schema has a version that release lacks, it refuses with its "newer"
/// message and changes nothing; when the schema is the same (a release without a migration),
/// it reads the state and plans no changes.
fn downgrade_to_the_previous_release(db: &Db) {
    let Ok(prev) = std::env::var("OXID_PREV_BIN") else {
        eprintln!("skipped: OXID_PREV_BIN unset (the path of the previous released binary)");
        return;
    };
    let w = World::new(db);
    let dir = w.path("downgrade");
    std::fs::create_dir_all(&dir).unwrap();
    write(&dir, &config(&[("a", "candidate"), ("b", "candidate")]));
    ok(w.run(&dir, &["init"]));
    ok(w.apply(&dir, &[]));
    let ours: i64 = w.query(&dir, "SELECT MAX(version) AS v FROM schema_migrations")[0]["v"]
        .as_i64()
        .unwrap();
    let theirs = schema_of(&prev);
    let before = dump(&w, &dir);
    assert!(
        before.iter().any(|r| r.contains("terraform_data.b")),
        "{before:?}"
    );
    let o = released(&w, &prev, &dir, &["plan", "-detailed-exitcode"]);
    if theirs < ours {
        let t = fails(o);
        assert!(
            t.contains(&format!(
                "schema version {ours} is newer than this oxid supports"
            )),
            "{t}"
        );
        assert_eq!(dump(&w, &dir), before, "the refused open changed the state");
    } else {
        assert_eq!(
            o.status.code(),
            Some(0),
            "schema {ours} for both: {}",
            text(&o)
        );
        assert!(text(&o).contains("No changes"), "{}", text(&o));
    }
    // This build still plans no changes either way.
    let o = w.run(&dir, &["plan", "-detailed-exitcode"]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
}

both!(
    downgrade_to_the_previous_release,
    downgrade_to_the_previous_release_sqlite,
    downgrade_to_the_previous_release_postgres
);

#[test]
#[ignore = "needs OXID_TEST_RELEASE_0_10_0, the released binary"]
fn release_0_10_0_round_trip_sqlite() {
    release_0_10_0_round_trip(&Db::Sqlite);
}

#[cfg(feature = "postgres")]
#[test]
#[ignore = "needs OXID_TEST_RELEASE_0_10_0, the released binary"]
fn release_0_10_0_round_trip_postgres() {
    if let Some(db) = Db::pg() {
        release_0_10_0_round_trip(&db);
    }
}

/// Scenario 5c: a copy without `.git` (a tarball in CI) over rows written from a checkout: its
/// update and delete are refused, its creates are not, and nothing loses its writer.
fn no_git_over_recorded_rows(db: &Db) {
    let w = World::new(db);
    let main = base(&w, &[("a", "1"), ("b", "1")]);
    let plain = w.path("plain");
    std::fs::create_dir_all(&plain).unwrap();
    write(&plain, &config(&[("a", "2")]));
    ok(w.run(&plain, &["init"]));
    let t = fails(w.apply(&plain, &[]));
    assert!(
        t.contains("terraform_data.a (") && t.contains("terraform_data.b (delete)"),
        "{t}"
    );
    assert_eq!(w.refused_code(&plain), "stale_config");
    write(&plain, &config(&[("a", "1"), ("b", "1"), ("c", "1")]));
    ok(w.apply(&plain, &[]));
    let rows = w.query(
        &main,
        "SELECT address, config_commit FROM resources ORDER BY address",
    );
    assert!(rows[0]["config_commit"].is_string() && rows[1]["config_commit"].is_string());
    assert!(rows[2]["config_commit"].is_null(), "{rows:?}");
}
both!(
    no_git_over_recorded_rows,
    no_git_over_recorded_rows_sqlite,
    no_git_over_recorded_rows_postgres
);

/// Scenario 9: A removes a resource and applies; B (older) still declares it: refused.
fn recreate_refused(db: &Db) {
    let w = World::new(db);
    let main = base(&w, &[("keep", "1"), ("gone", "1")]);
    let a = checkout(&w, &main, "a", &[]);
    let b = checkout(&w, &main, "b", &[]);
    write(&a, &config(&[("keep", "1")]));
    commit(&a, "remove gone");
    ok(w.apply(&a, &[]));
    write(&b, &config(&[("keep", "1"), ("gone", "1"), ("other", "1")]));
    commit(&b, "other");
    let t = fails(w.apply(&b, &[]));
    assert!(t.contains("terraform_data.gone (re-create)"), "{t}");
    assert_eq!(w.addresses(&main), ["terraform_data.keep"]);
}
both!(
    recreate_refused,
    recreate_refused_sqlite,
    recreate_refused_postgres
);

/// A resource with `lifecycle { destroy = false }` that B (older) does not declare would be
/// forgotten: refused like a delete.
fn inferred_forget_refused(db: &Db) {
    let w = World::new(db);
    let main = base(&w, &[("keep", "1")]);
    let a = checkout(&w, &main, "a", &[]);
    let b = checkout(&w, &main, "b", &[]);
    std::fs::write(
        a.join("kept.tf"),
        "resource \"terraform_data\" \"kept\" {\n  input = \"a\"\n  lifecycle {\n    destroy = false\n  }\n}\n",
    )
    .unwrap();
    commit(&a, "kept");
    ok(w.apply(&a, &[]));
    write(&b, &config(&[("keep", "2")]));
    commit(&b, "b");
    let t = fails(w.apply(&b, &[]));
    assert!(t.contains("terraform_data.kept (forget)"), "{t}");
    assert_eq!(w.addresses(&main).len(), 2);
}
both!(
    inferred_forget_refused,
    inferred_forget_refused_sqlite,
    inferred_forget_refused_postgres
);

/// The upgrade: a SQLite database written by the released 0.10.0 binary opens, migrates to 11,
/// plans no changes and applies.
#[test]
fn database_from_0_10_0_upgrades() {
    let w = World::new(&Db::Sqlite);
    let dir = w.path("upgrade");
    std::fs::create_dir_all(&dir).unwrap();
    let fixture =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/upgrade/oxid-0.10.0.db");
    std::fs::copy(fixture, w.state().join("oxid.db")).unwrap();
    std::fs::write(
        dir.join("main.tf"),
        "resource \"terraform_data\" \"kept\" {\n  input = \"from-0.10\"\n}\n\noutput \"kept\" {\n  value = terraform_data.kept.output\n}\n",
    )
    .unwrap();
    let o = w.run(&dir, &["plan", "-detailed-exitcode"]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    let version = w.query(&dir, "SELECT MAX(version) AS v FROM schema_migrations");
    assert_eq!(version[0]["v"], oxid::state::migration::LATEST_VERSION);
    std::fs::write(
        dir.join("main.tf"),
        "resource \"terraform_data\" \"kept\" {\n  input = \"from-0.11\"\n}\n",
    )
    .unwrap();
    ok(w.apply(&dir, &[]));
    let rows = w.query(&dir, "SELECT attributes_json, config_hash FROM resources");
    assert!(rows[0]["attributes_json"]["input"]
        .to_string()
        .contains("from-0.11"));
    assert!(rows[0]["config_hash"].is_string());
}

// ─── Team-trust follow-ups (prd/0011-team-trust.md section 14) ───

/// T0, delete-only revert: main adds `gone`; B (with it) only deletes it, which returns its
/// tree to the base commit's; A (still declaring it) would re-create it: refused.
fn revert_to_an_earlier_tree_refused(db: &Db) {
    let w = World::new(db);
    let main = old_base(&w, &[("keep", "1")]);
    write(&main, &config(&[("keep", "1"), ("gone", "1")]));
    commit(&main, "add gone");
    ok(w.apply(&main, &[]));
    let a = checkout(&w, &main, "a", &[]);
    let b = checkout(&w, &main, "b", &[]);
    write(&b, &config(&[("keep", "1")]));
    commit(&b, "delete gone");
    ok(w.apply(&b, &[]));
    let t = fails(w.apply(&a, &[]));
    assert!(t.contains("terraform_data.gone (re-create)"), "{t}");
    assert_eq!(w.refused_code(&a), "stale_config");
    // With B's commit fetched into A (its branch here, not merged): still refused.
    git(&a, &["fetch", "-q", b.to_str().unwrap(), "main:b"]);
    let t = fails(w.apply(&a, &[]));
    assert!(t.contains("terraform_data.gone (re-create)"), "{t}");
    assert_eq!(w.addresses(&main), ["terraform_data.keep"]);
}
both!(
    revert_to_an_earlier_tree_refused,
    revert_to_an_earlier_tree_refused_sqlite,
    revert_to_an_earlier_tree_refused_postgres
);

/// T0, attribute revert: main sets `r` to 1; B sets it back to the base's 0 (the base tree); A
/// (at main's commit, r = 1) would undo B: refused, and `r` stays 0.
fn attribute_revert_refused(db: &Db) {
    let w = World::new(db);
    let main = old_base(&w, &[("r", "0")]);
    write(&main, &config(&[("r", "1")]));
    commit(&main, "r=1");
    ok(w.apply(&main, &[]));
    let a = checkout(&w, &main, "a", &[]);
    let b = checkout(&w, &main, "b", &[]);
    write(&b, &config(&[("r", "0")]));
    commit(&b, "r back to 0");
    ok(w.apply(&b, &[]));
    write(&a, &config(&[("r", "1"), ("other", "1")]));
    commit(&a, "other");
    let t = fails(w.apply(&a, &[]));
    assert!(
        t.contains("terraform_data.r (update)") || t.contains("terraform_data.r (replace)"),
        "{t}"
    );
    let rows = w.query(&main, "SELECT attributes_json FROM resources");
    assert!(rows[0]["attributes_json"]["input"]
        .to_string()
        .contains('0'));
}
both!(
    attribute_revert_refused,
    attribute_revert_refused_sqlite,
    attribute_revert_refused_postgres
);

/// T2 and T4: the refusal names the writer and its full run id, and offers `-target` for the
/// new resources; `-allow-stale-for` lets only its address through.
fn allow_stale_for_and_refusal_text(db: &Db) {
    let w = World::new(db);
    let main = base(&w, &[("base", "0")]);
    let a = checkout(&w, &main, "a", &[]);
    let b = checkout(&w, &main, "b", &[]);
    std::fs::write(b.join("b.tf"), config(&[("b1", "b"), ("b2", "b")])).unwrap();
    commit(&b, "b");
    ok(w.apply(&b, &[]));
    let run = w.query(
        &main,
        "SELECT config_run_id FROM resources WHERE address = 'terraform_data.b1'",
    )[0]["config_run_id"]
        .as_str()
        .unwrap()
        .to_string();
    std::fs::write(a.join("a.tf"), config(&[("from_a", "a")])).unwrap();
    commit(&a, "a");
    let t = fails(w.apply(&a, &[]));
    assert!(t.contains(&format!("(run {run})")), "the full run id:\n{t}");
    assert!(t.contains("just now"), "how long ago:\n{t}");
    assert!(
        t.contains("`oxid apply -target=terraform_data.from_a`"),
        "the creates-only escape:\n{t}"
    );
    // One of the two let through: still refused, naming only the other.
    let t = fails(w.apply(&a, &["-allow-stale-for=terraform_data.b1"]));
    assert!(
        t.contains("terraform_data.b2 (delete)") && !t.contains("terraform_data.b1 (delete)"),
        "{t}"
    );
    assert_eq!(
        w.addresses(&main).len(),
        3,
        "nothing applied while one is refused"
    );
    // Agent mode: the override is for a human.
    let o = w
        .cmd(&a, &["apply", "-auto-approve", "-allow-stale"])
        .env("OXID_AGENT_ID", "bot")
        .output()
        .unwrap();
    let t = fails(o);
    assert!(t.contains("for a human"), "{t}");
    assert_eq!(w.refused_code(&a), "approval_required");
    // Both let through, in a saved plan: its apply carries them (as Atlantis applies the plan
    // file without the comment's flags), but not for an agent.
    ok(w.run(
        &a,
        &[
            "plan",
            "-out=p.tfplan",
            "-allow-stale-for=terraform_data.b1",
            "-allow-stale-for=terraform_data.b2",
        ],
    ));
    let o = w
        .cmd(&a, &["apply", "-auto-approve", "p.tfplan"])
        .env("OXID_AGENT_ID", "bot")
        .output()
        .unwrap();
    let t = fails(o);
    assert!(t.contains("for a human"), "{t}");
    // Applied, and the run records exactly those.
    ok(w.apply(&a, &["p.tfplan"]));
    assert_eq!(
        w.addresses(&main),
        ["terraform_data.base", "terraform_data.from_a"]
    );
    let run = w.query(
        &main,
        "SELECT allow_stale, provenance_json FROM runs WHERE operation = 'apply' AND status = 'succeeded' ORDER BY started_at DESC LIMIT 1",
    );
    assert!(truthy(&run[0]["allow_stale"]));
    assert_eq!(
        run[0]["provenance_json"]["stale_overridden"],
        serde_json::json!(["terraform_data.b1", "terraform_data.b2"])
    );
}
both!(
    allow_stale_for_and_refusal_text,
    allow_stale_for_and_refusal_text_sqlite,
    allow_stale_for_and_refusal_text_postgres
);

/// T1: the refusal as data: `details.stale` and `next` in `apply -json`'s diagnostic, and the
/// error document on stdout of `plan --json`.
fn refusal_as_json(db: &Db) {
    let w = World::new(db);
    let main = base(&w, &[("base", "0")]);
    let a = checkout(&w, &main, "a", &[]);
    let b = checkout(&w, &main, "b", &[]);
    std::fs::write(b.join("b.tf"), config(&[("from_b", "b")])).unwrap();
    commit(&b, "b");
    ok(w.apply(&b, &[]));
    let o = w.run(&a, &["apply", "-auto-approve", "-json"]);
    assert!(!o.status.success());
    let stdout = String::from_utf8_lossy(&o.stdout).to_string();
    let diagnostic = (stdout.lines())
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .find(|v| v["diagnostic"]["code"] == "stale_config")
        .unwrap_or_else(|| panic!("no stale_config diagnostic:\n{stdout}"));
    let d = &diagnostic["diagnostic"];
    assert_eq!(d["next"], "ask_human");
    assert_eq!(d["details"]["stale"][0]["address"], "terraform_data.from_b");
    assert_eq!(d["details"]["stale"][0]["reason"], "not_contained");
    assert!(d["details"]["stale"][0]["last_run_id"].is_string());

    let o = w.run(&a, &["plan", "--json"]);
    assert!(!o.status.success());
    let doc: serde_json::Value = serde_json::from_slice(&o.stdout)
        .unwrap_or_else(|_| panic!("no error document:\n{}", text(&o)));
    assert_eq!(doc["error"]["code"], "stale_config");
    assert_eq!(doc["error"]["next"], "ask_human");
    assert_eq!(doc["error"]["details"]["stale"][0]["action"], "delete");
}
both!(
    refusal_as_json,
    refusal_as_json_sqlite,
    refusal_as_json_postgres
);

/// T5 and T2: pin history in the runs (the pinned commit, the one removed, an advance's from
/// and to), and pin changes refused in agent mode.
fn pin_history(db: &Db) {
    let w = World::new(db);
    let main = base(&w, &[("r", "1")]);
    let first = git(&main, &["rev-parse", "HEAD"]);
    let o = w
        .cmd(&main, &["workspace", "pin", "HEAD"])
        .env("OXID_AGENT_ID", "bot")
        .output()
        .unwrap();
    fails(o);
    assert_eq!(w.refused_code(&main), "approval_required");
    ok(w.run(&main, &["workspace", "pin", "HEAD", "-advance"]));
    write(&main, &config(&[("r", "2")]));
    let second = commit(&main, "second");
    ok(w.apply(&main, &[]));
    let o = w
        .cmd(&main, &["workspace", "unpin"])
        .env("OXID_AGENT_ID", "bot")
        .output()
        .unwrap();
    fails(o);
    ok(w.run(&main, &["workspace", "unpin"]));
    let runs = w.query(
        &main,
        "SELECT operation, provenance_json FROM runs WHERE status = 'succeeded' \
         AND operation IN ('workspace pin', 'workspace unpin', 'apply') ORDER BY started_at",
    );
    let pins: Vec<(String, serde_json::Value)> = (runs.iter())
        .filter(|r| !r["provenance_json"]["pin"].is_null())
        .map(|r| {
            (
                r["operation"].as_str().unwrap().to_string(),
                r["provenance_json"]["pin"].clone(),
            )
        })
        .collect();
    assert_eq!(pins.len(), 3, "{runs:?}");
    assert_eq!(pins[0].0, "workspace pin");
    assert_eq!(pins[0].1["commit"], first.as_str());
    assert_eq!(pins[0].1["advance"], true);
    assert_eq!(pins[1].0, "apply");
    assert_eq!(pins[1].1, serde_json::json!({"from": first, "to": second}));
    assert_eq!(pins[2].0, "workspace unpin");
    assert_eq!(pins[2].1["removed"]["commit"], second.as_str());
}
both!(pin_history, pin_history_sqlite, pin_history_postgres);

/// Workflows F-4: an old CI job re-run in a depth-1 clone after a newer commit's run wrote the
/// row would revert it: refused (only a commit made after the write is warned).
fn shallow_rerun_of_an_old_job_refused(db: &Db) {
    let w = World::new(db);
    let main = old_base(&w, &[("r", "1")]);
    write(&main, &config(&[("r", "2")]));
    commit(&main, "v2");
    // The old job's clone, made now, of the commit that set r = 2.
    let old = checkout(&w, &main, "old", &["--depth=1"]);
    write(&main, &config(&[("r", "3")]));
    commit(&main, "v3");
    std::thread::sleep(std::time::Duration::from_millis(1100));
    ok(w.apply(&main, &[]));
    let t = fails(w.apply(&old, &[]));
    assert!(
        t.contains("after this configuration's commit was made"),
        "{t}"
    );
    let rows = w.query(&main, "SELECT attributes_json FROM resources");
    assert!(rows[0]["attributes_json"]["input"]
        .to_string()
        .contains('3'));
}
both!(
    shallow_rerun_of_an_old_job_refused,
    shallow_rerun_of_an_old_job_refused_sqlite,
    shallow_rerun_of_an_old_job_refused_postgres
);

/// Workflows F-5: a hotfix applied from a dirty checkout, then committed and applied clean from
/// it: the row's uncommitted-writer mark clears, so another checkout can change it.
fn dirty_mark_clears_once_committed(db: &Db) {
    let w = World::new(db);
    let main = base(&w, &[("r", "1")]);
    let laptop = checkout(&w, &main, "laptop", &[]);
    write(&laptop, &config(&[("r", "hotfix")]));
    ok(w.apply(&laptop, &[]));
    git(&laptop, &["commit", "-q", "-am", "hotfix"]);
    // The clean run of the same files: no changes, and the mark clears.
    let t = ok(w.apply(&laptop, &[]));
    assert!(t.contains("No changes"), "{t}");
    let row = w.query(&main, "SELECT config_dirty FROM resources");
    assert!(!truthy(&row[0]["config_dirty"]), "{row:?}");
    // CI (another checkout) changes it next.
    let ci = checkout(&w, &laptop, "ci", &[]);
    write(&ci, &config(&[("r", "2")]));
    commit(&ci, "r=2");
    ok(w.apply(&ci, &[]));
}
both!(
    dirty_mark_clears_once_committed,
    dirty_mark_clears_once_committed_sqlite,
    dirty_mark_clears_once_committed_postgres
);

/// T4: a copy without `.git` says so, and points at a checkout, not at merging.
fn no_git_refusal_wording(db: &Db) {
    let w = World::new(db);
    let _main = base(&w, &[("a", "1")]);
    let plain = w.path("plain");
    std::fs::create_dir_all(&plain).unwrap();
    write(&plain, &config(&[("a", "2")]));
    ok(w.run(&plain, &["init"]));
    let t = fails(w.apply(&plain, &[]));
    assert!(
        t.contains("this configuration is not in a git repository"),
        "{t}"
    );
    assert!(t.contains("Run from a git checkout"), "{t}");
    assert!(!t.contains("at none"), "{t}");
}
both!(
    no_git_refusal_wording,
    no_git_refusal_wording_sqlite,
    no_git_refusal_wording_postgres
);

/// Workflows F-11: `workspace new` and `select` with state on PostgreSQL (or a new SQLite
/// directory) and no working directory yet.
fn workspace_select_without_working_dir(db: &Db) {
    let w = World::new(db);
    let dir = w.path("fresh");
    std::fs::create_dir_all(&dir).unwrap();
    write(&dir, &config(&[("a", "1")]));
    let state = w.path("not-yet");
    let run = |args: &[&str]| {
        let cmd = w.cmd(&dir, &[]);
        let mut real = Command::new(env!("CARGO_BIN_EXE_oxid"));
        real.current_dir(&dir)
            .args(["-c", ".", "-w", state.to_str().unwrap()])
            .args(args);
        for (k, v) in cmd.get_envs() {
            match v {
                Some(v) => real.env(k, v),
                None => real.env_remove(k),
            };
        }
        real.stdin(Stdio::null()).output().unwrap()
    };
    // On PostgreSQL the database exists and this directory never had a working directory.
    match w.env.is_empty() {
        true => ok(run(&["init"])),
        false => ok(w.run(&dir, &["init"])),
    };
    ok(run(&["workspace", "new", "stage"]));
    assert_eq!(
        std::fs::read_to_string(state.join(".workspace")).unwrap(),
        "stage"
    );
    ok(run(&["workspace", "select", "default"]));
}
both!(
    workspace_select_without_working_dir,
    workspace_select_without_working_dir_sqlite,
    workspace_select_without_working_dir_postgres
);

// ─── Depth-1 writes, squashes after the main line moved, pins (QA follow-ups) ───

/// A depth-1 update keeps the writer it could not check; an older full checkout that contains
/// that writer but not the depth-1 run's commit would undo the update: refused. The depth-1
/// flow itself keeps updating (each next commit has the last run's commit as its parent).
fn shallow_write_is_not_undone_by_an_older_checkout(db: &Db) {
    let w = World::new(db);
    let main = old_base(&w, &[("r", "v1")]);
    // The two commits come after the base's apply, as later commits do.
    std::thread::sleep(std::time::Duration::from_millis(1100));
    write(&main, &config(&[("r", "v2")]));
    let c2 = commit(&main, "v2");
    write(&main, &config(&[("r", "v3")]));
    commit(&main, "v3");
    let shallow = checkout(&w, &main, "shallow", &["--depth=1"]);
    let t = ok(w.apply(&shallow, &[]));
    assert!(t.contains("cannot be checked"), "{t}");
    let input = |w: &World| {
        w.query(&main, "SELECT attributes_json FROM resources")[0]["attributes_json"]["input"]
            .to_string()
    };
    assert!(input(&w).contains("v3"));
    // An older full checkout (at v2): it contains the kept writer, not the depth-1 run's commit.
    let old = checkout(&w, &main, "old", &[]);
    git(&old, &["checkout", "-q", &c2]);
    let t = fails(w.apply(&old, &[]));
    assert!(t.contains("terraform_data.r (update)"), "{t}");
    assert!(t.contains("last changed by a run whose commit"), "{t}");
    assert_eq!(w.refused_code(&old), "stale_config");
    assert!(input(&w).contains("v3"), "v3 kept");
    // The next depth-1 job (a child of the last run's commit) still updates.
    std::thread::sleep(std::time::Duration::from_millis(1100));
    write(&main, &config(&[("r", "v4")]));
    commit(&main, "v4");
    let next = checkout(&w, &main, "next", &["--depth=1"]);
    ok(w.apply(&next, &[]));
    assert!(input(&w).contains("v4"));
}
both!(
    shallow_write_is_not_undone_by_an_older_checkout,
    shallow_write_is_not_undone_by_an_older_checkout_sqlite,
    shallow_write_is_not_undone_by_an_older_checkout_postgres
);

/// A branch squash-merged after the main line moved elsewhere in the repository (not in the
/// configuration's files): the main line's next change is contained by the configuration files'
/// hash. Moved in the configuration's own directory: refused, one -allow-stale-for takes the
/// resource over, and later changes need no flag. `keep`: the merged branch is still here.
fn squash_after_main_moved_with(db: &Db, keep: bool) {
    let w = World::new(db);
    let main = old_base(&w, &[("r", "1")]);
    let feat = checkout(&w, &main, "feat", &[]);
    write(&feat, &config(&[("r", "1"), ("x", "f")]));
    commit(&feat, "feature");
    ok(w.apply(&feat, &[]));
    // The main line moves outside the configuration (a file in another directory).
    std::fs::create_dir_all(main.join("docs")).unwrap();
    std::fs::write(main.join("docs/notes.txt"), "moved\n").unwrap();
    commit(&main, "docs");
    std::thread::sleep(std::time::Duration::from_millis(1100));
    git(&main, &["fetch", "-q", feat.to_str().unwrap(), "main:feat"]);
    git(&main, &["merge", "-q", "--squash", "feat"]);
    commit(&main, "squash");
    if !keep {
        git(&main, &["branch", "-q", "-D", "feat"]);
    }
    let fresh = checkout(&w, &main, "fresh", &[]);
    write(&fresh, &config(&[("r", "1"), ("x", "g")]));
    commit(&fresh, "change x");
    ok(w.apply(&fresh, &[]));

    // Moved in the configuration's own files: a human takes the resource over once.
    git(
        &main,
        &[
            "pull",
            "-q",
            "--no-rebase",
            "--no-edit",
            fresh.to_str().unwrap(),
            "main",
        ],
    );
    let feat2 = checkout(&w, &main, "feat2", &[]);
    std::fs::write(feat2.join("y.tf"), config(&[("y", "f")])).unwrap();
    commit(&feat2, "feature 2");
    ok(w.apply(&feat2, &[]));
    std::fs::write(main.join("other.tf"), config(&[("o", "1")])).unwrap();
    commit(&main, "other");
    ok(w.apply(&main, &["-target=terraform_data.o"]));
    std::thread::sleep(std::time::Duration::from_millis(1100));
    git(
        &main,
        &["fetch", "-q", feat2.to_str().unwrap(), "main:feat2"],
    );
    git(&main, &["merge", "-q", "--squash", "feat2"]);
    commit(&main, "squash 2");
    git(&main, &["branch", "-q", "-D", "feat2"]);
    let fresh2 = checkout(&w, &main, "fresh2", &[]);
    std::fs::write(fresh2.join("y.tf"), config(&[("y", "g")])).unwrap();
    commit(&fresh2, "change y");
    let t = fails(w.apply(&fresh2, &[]));
    assert!(
        t.contains("terraform_data.y (update)") && t.contains("once"),
        "{t}"
    );
    ok(w.apply(&fresh2, &["-allow-stale-for=terraform_data.y"]));
    std::fs::write(fresh2.join("y.tf"), config(&[("y", "h")])).unwrap();
    commit(&fresh2, "change y again");
    ok(w.apply(&fresh2, &[]));
}
fn squash_after_main_moved(db: &Db) {
    squash_after_main_moved_with(db, false);
}
both!(
    squash_after_main_moved,
    squash_after_main_moved_sqlite,
    squash_after_main_moved_postgres
);
fn squash_after_main_moved_branch_kept(db: &Db) {
    squash_after_main_moved_with(db, true);
}
both!(
    squash_after_main_moved_branch_kept,
    squash_after_main_moved_branch_kept_sqlite,
    squash_after_main_moved_branch_kept_postgres
);

/// Atlantis's merge checkout end to end: the apply runs from a local merge commit of the pull
/// request (never pushed); the forge then merges the branch with a merge commit. A fresh clone
/// of main (without the local merge) changing the resource is refused once (the branch head,
/// made before the run with the writer's tree, cannot be told from an old state); a human's
/// `-allow-stale-for` takes it over, and later changes need no flag.
fn atlantis_merge_checkout(db: &Db) {
    let w = World::new(db);
    let main = old_base(&w, &[("r", "1")]);
    let pr = checkout(&w, &main, "pr", &[]);
    write(&pr, &config(&[("r", "1"), ("x", "f")]));
    commit(&pr, "pull request");
    let atlantis = checkout(&w, &main, "atlantis", &[]);
    git(&atlantis, &["fetch", "-q", pr.to_str().unwrap(), "main"]);
    git(
        &atlantis,
        &[
            "merge",
            "-q",
            "--no-ff",
            "-m",
            "atlantis-merge",
            "FETCH_HEAD",
        ],
    );
    ok(w.apply(&atlantis, &[]));
    // The forge merges the branch after the run.
    std::thread::sleep(std::time::Duration::from_millis(1100));
    git(&main, &["fetch", "-q", pr.to_str().unwrap(), "main:pr"]);
    git(
        &main,
        &["merge", "-q", "--no-ff", "-m", "forge merge", "pr"],
    );
    let fresh = checkout(&w, &main, "fresh", &[]);
    write(&fresh, &config(&[("r", "1"), ("x", "g")]));
    commit(&fresh, "change x");
    let t = fails(w.apply(&fresh, &[]));
    assert!(
        t.contains("terraform_data.x (update)") || t.contains("terraform_data.x (replace)"),
        "{t}"
    );
    assert_eq!(w.refused_code(&fresh), "stale_config");
    ok(w.apply(&fresh, &["-allow-stale-for=terraform_data.x"]));
    write(&fresh, &config(&[("r", "1"), ("x", "h")]));
    commit(&fresh, "change x again");
    ok(w.apply(&fresh, &[]));
}
both!(
    atlantis_merge_checkout,
    atlantis_merge_checkout_sqlite,
    atlantis_merge_checkout_postgres
);

/// Advance mode: a full apply with no changes still moves the pin to its commit, recorded.
fn pin_advances_without_changes(db: &Db) {
    let w = World::new(db);
    let main = base(&w, &[("r", "1")]);
    ok(w.run(&main, &["workspace", "pin", "HEAD", "-advance"]));
    std::fs::write(main.join("README.md"), "docs only\n").unwrap();
    let next = commit(&main, "readme");
    let t = ok(w.apply(&main, &[]));
    assert!(t.contains("pin advanced to"), "{t}");
    let pin = w.query(&main, "SELECT pin_commit FROM workspaces");
    assert_eq!(pin[0]["pin_commit"], next.as_str());
}
both!(
    pin_advances_without_changes,
    pin_advances_without_changes_sqlite,
    pin_advances_without_changes_postgres
);

/// #82: every forget of a stored row is a removal. A raises `count` on a resource with
/// `lifecycle { destroy = false }` and creates `r[1]`; B, without A's commit, would forget it
/// (reason `forgot_because_lifecycle_destroy_in_config`, unchecked in 0.11.1): refused, and the
/// row stays.
fn forget_by_count_refused(db: &Db) {
    let w = World::new(db);
    let block = |count: u32| {
        format!(
            "resource \"terraform_data\" \"r\" {{\n  count = {count}\n  input = \"x\"\n  lifecycle {{\n    destroy = false\n  }}\n}}\n"
        )
    };
    let main = w.repo("main", &block(1));
    ignore_state(&main);
    commit(&main, "ignore");
    ok(w.run(&main, &["init"]));
    ok(w.apply(&main, &[]));
    let a = checkout(&w, &main, "a", &[]);
    let b = checkout(&w, &main, "b", &[]);
    write(&a, &block(2));
    commit(&a, "two");
    ok(w.apply(&a, &[]));
    let t = fails(w.apply(&b, &[]));
    assert!(t.contains("terraform_data.r[1] (forget)"), "{t}");
    assert_eq!(w.refused_code(&b), "stale_config");
    assert_eq!(
        w.addresses(&main),
        ["terraform_data.r[0]", "terraform_data.r[1]"]
    );
}
both!(
    forget_by_count_refused,
    forget_by_count_refused_sqlite,
    forget_by_count_refused_postgres
);

/// #58: git failing inside a repository (`dubious ownership`, as in CI containers whose checkout
/// another user owns) is warned on every run, naming git's error; the guard does not pass
/// silently: an update over a row written from a commit is refused.
#[test]
fn git_failure_in_a_repository_is_warned() {
    let w = World::new(&Db::Sqlite);
    let main = base(&w, &[("r", "1")]);
    write(&main, &config(&[("r", "2")]));
    commit(&main, "two");
    let plan = |args: &[&str]| {
        w.cmd(&main, args)
            .env("GIT_TEST_ASSUME_DIFFERENT_OWNER", "1")
            .output()
            .unwrap()
    };
    let t = fails(plan(&["plan"]));
    assert!(
        t.contains("git failed in this repository") && t.contains("dubious ownership"),
        "{t}"
    );
    assert!(t.contains("terraform_data.r (update)"), "{t}");
    // The refusal names git's error, not "no repository", and says `git_failed`.
    assert!(
        t.contains("git failed in this configuration's repository")
            && !t.contains("not in a git repository"),
        "{t}"
    );
    assert_eq!(w.refused_code(&main), "stale_config");
    let t = fails(plan(&["plan", "-json"]));
    assert!(t.contains("\"reason\":\"git_failed\""), "{t}");
    // Rows written while git fails record no commit; a later update over them is let through,
    // warned as unchecked.
    let w = World::new(&Db::Sqlite);
    let dir = w.repo("main", &config(&[("s", "1")]));
    ignore_state(&dir);
    commit(&dir, "ignore");
    let run = |args: &[&str]| {
        w.cmd(&dir, args)
            .env("GIT_TEST_ASSUME_DIFFERENT_OWNER", "1")
            .output()
            .unwrap()
    };
    ok(run(&["init"]));
    ok(run(&["apply", "-auto-approve"]));
    write(&dir, &config(&[("s", "2")]));
    commit(&dir, "two");
    let t = ok(run(&["apply", "-auto-approve"]));
    assert!(
        t.contains("git failed in this repository")
            && t.contains("This run records no commit either"),
        "{t}"
    );
}

/// #116: a plain plan file's revision is not trusted. Made in an old checkout before the
/// workspace was pinned, then edited to claim the pinned commit (its SHA-256 recomputed): the
/// apply checks the checkout's own commit, which does not contain the pin, and is refused.
fn edited_plan_revision_is_ignored(db: &Db) {
    let w = World::new(db);
    let main = base(&w, &[("r", "1")]);
    let old = checkout(&w, &main, "old", &[]);
    write(&old, &config(&[("r", "2")]));
    commit(&old, "old change");
    ok(w.run(&old, &["plan", "-out=p.tfplan"]));
    std::fs::write(main.join("other.txt"), "x\n").unwrap();
    let pinned = commit(&main, "pinned");
    let tree = git(&main, &["rev-parse", "HEAD^{tree}"]);
    ok(w.run(&main, &["workspace", "pin", &pinned]));
    let file = old.join("p.tfplan");
    let t = fails(w.run(&old, &["apply", "p.tfplan"]));
    assert!(t.contains("does not contain the pinned commit"), "{t}");
    // Claim the pinned commit and recompute the hash: the body's MAC still refuses it.
    use sha2::Digest;
    let mut v: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
    let mut body: serde_json::Value = serde_json::from_str(v["body"].as_str().unwrap()).unwrap();
    body["revision"]["commit"] = pinned.as_str().into();
    body["revision"]["tree"] = tree.as_str().into();
    let body = serde_json::to_string(&body).unwrap();
    v["sha256"] = hex::encode(sha2::Sha256::digest(body.as_bytes())).into();
    v["body"] = body.into();
    std::fs::write(&file, serde_json::to_vec(&v).unwrap()).unwrap();
    let t = fails(w.run(&old, &["apply", "p.tfplan"]));
    assert!(t.contains("its MAC does not check"), "{t}");
    let r = w.query(
        &main,
        "SELECT config_commit FROM resources WHERE address = 'terraform_data.r'",
    );
    assert_ne!(r[0]["config_commit"], pinned.as_str());
}
both!(
    edited_plan_revision_is_ignored,
    edited_plan_revision_is_ignored_sqlite,
    edited_plan_revision_is_ignored_postgres
);

/// An advancing pin moves only once the run's outputs are stored: an output that fails on a
/// no-change apply leaves the pin where it was, and that run is recorded failed.
fn failed_outputs_leave_the_pin(db: &Db) {
    let w = World::new(db);
    let main = base(&w, &[("r", "1")]);
    let first = git(&main, &["rev-parse", "HEAD"]);
    ok(w.run(&main, &["workspace", "pin", "HEAD", "-advance"]));
    // Unknown at plan, an error at apply.
    let output = "output \"o\" {\n  value = timeadd(timestamp(), \"not-a-duration\")\n}\n";
    write(&main, &format!("{}{output}", config(&[("r", "1")])));
    commit(&main, "bad output");
    let out = fails(w.apply(&main, &[]));
    let pin = w.query(
        &main,
        "SELECT pin_commit FROM workspaces WHERE name = 'default'",
    );
    assert_eq!(pin[0]["pin_commit"], first.as_str(), "{out}");
    let runs = w.query(
        &main,
        "SELECT status FROM runs WHERE operation = 'apply' ORDER BY started_at DESC",
    );
    assert_eq!(runs[0]["status"], "failed", "{runs:?}\n{out}");
}
both!(
    failed_outputs_leave_the_pin,
    failed_outputs_leave_the_pin_sqlite,
    failed_outputs_leave_the_pin_postgres
);
