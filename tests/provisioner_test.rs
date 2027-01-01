//! `local-exec` provisioners (design 0007, 4.2) and the lazy refusal of the others (3.3),
//! through the CLI with `terraform_data` (built in, no download), on SQLite and, with
//! `OXID_TEST_PG_URL`, on PostgreSQL (each test in its own schema). Expected text and state
//! were compared with `tofu apply` 1.11.5 on the same configurations.

#![cfg(unix)]

#[cfg(feature = "postgres")]
mod common;

use std::path::Path;
use std::process::{Command, Output, Stdio};

/// Where the state lives: the test's SQLite file, or its own PostgreSQL schema.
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
                    let _ = sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
                        .execute(&pool)
                        .await;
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
            let Some(url) = common::pg_url() else {
                return;
            };
            let schema = format!("oxid_t_{}", uuid::Uuid::new_v4().simple());
            $scenario(&Db::Pg { url, schema });
        }
    };
}

struct Project {
    dir: tempfile::TempDir,
    env: Vec<(&'static str, String)>,
}

impl Project {
    fn new(db: &Db, config: &str) -> Project {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("main.tf"), config).unwrap();
        let p = Project { dir, env: db.env() };
        ok(p.run(&["init"], &[]));
        p
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    fn write(&self, config: &str) {
        std::fs::write(self.path().join("main.tf"), config).unwrap();
    }

    fn cmd(&self, args: &[&str], env: &[(&str, &str)]) -> Command {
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
        for (k, v) in env {
            cmd.env(k, v);
        }
        cmd
    }

    fn run(&self, args: &[&str], env: &[(&str, &str)]) -> Output {
        self.cmd(args, env).output().unwrap()
    }

    fn apply(&self, env: &[(&str, &str)]) -> Output {
        self.run(&["apply", "-auto-approve"], env)
    }

    fn file(&self, name: &str) -> String {
        std::fs::read_to_string(self.path().join(name)).unwrap_or_default()
    }

    /// The first column of each row of `sql` (text), read from the database directly.
    fn query(&self, sql: &str) -> Vec<String> {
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

    /// `address status` of every resource row, sorted.
    fn statuses(&self) -> Vec<String> {
        let mut all = self.query("SELECT address || ' ' || status FROM resources");
        all.sort();
        all
    }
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
    assert!(o.status.success(), "command failed ({}):\n{t}", o.status);
    t
}

#[track_caller]
fn fails(o: Output) -> String {
    let t = text(&o);
    assert!(!o.status.success(), "command succeeded:\n{t}");
    t
}

#[track_caller]
fn before(text: &str, earlier: &str, later: &str) {
    let at = |s: &str| {
        text.find(s)
            .unwrap_or_else(|| panic!("no {s:?} in:\n{text}"))
    };
    assert!(
        at(earlier) < at(later),
        "{earlier:?} after {later:?}:\n{text}"
    );
}

// ─── Create time ─────────────────────────────────────────────────────────────

fn create_time(db: &Db) {
    let config = |v: &str| {
        format!(
            r#"
resource "terraform_data" "a" {{
  input = "{v}"
  provisioner "local-exec" {{
    command = "echo first ${{self.id}} >> log; echo printed"
  }}
  provisioner "local-exec" {{
    command = "echo second >> log"
  }}
}}
"#
        )
    };
    let p = Project::new(db, &config("one"));
    let out = ok(p.apply(&[]));
    // OpenTofu's lines, and "Creation complete" after the provisioners.
    before(
        &out,
        "terraform_data.a: Provisioning with 'local-exec'...",
        "terraform_data.a (local-exec): printed",
    );
    assert!(
        out.contains(
            r#"terraform_data.a (local-exec): Executing: ["/bin/sh" "-c" "echo second >> log"]"#
        ),
        "{out}"
    );
    before(
        &out,
        "(local-exec): printed",
        "terraform_data.a: Creation complete",
    );
    let log = p.file("log");
    let lines: Vec<&str> = log.lines().collect();
    assert_eq!(lines.len(), 2, "{log}");
    assert!(
        lines[0].starts_with("first ") && lines[0].len() > 10,
        "{log}"
    );
    assert_eq!(lines[1], "second");
    assert_eq!(p.statuses(), ["terraform_data.a created"]);
    // Saved tainted first, then untainted once they succeeded.
    let mut actions = p.query("SELECT action FROM resource_history");
    actions.sort();
    assert_eq!(actions, ["create", "untaint"]);
    // Not on an update.
    let out = ok(p.apply(&[]));
    assert!(!out.contains("Provisioning"), "{out}");
    p.write(&config("two"));
    let out = ok(p.apply(&[]));
    assert!(!out.contains("Provisioning"), "{out}");
    assert_eq!(p.file("log").lines().count(), 2);
}
both!(
    create_time,
    test_create_time_provisioners_run_once_in_order_sqlite,
    test_create_time_provisioners_run_once_in_order_postgres
);

fn arguments(db: &Db) {
    let p = Project::new(
        db,
        r#"
variable "pw" {
  type      = string
  sensitive = true
  default   = "hunter2-hunter2"
}
resource "terraform_data" "a" {
  provisioner "local-exec" {
    command     = "echo \"$X\" > got; pwd > where; echo shown"
    interpreter = ["/bin/sh", "-c"]
    environment = { X = "from-env" }
    working_dir = "sub"
    quiet       = true
  }
}
resource "terraform_data" "s" {
  depends_on = [terraform_data.a]
  provisioner "local-exec" {
    command = "echo ${var.pw}; echo two"
  }
}
"#,
    );
    std::fs::create_dir(p.path().join("sub")).unwrap();
    let out = ok(p.apply(&[]));
    assert!(
        out.contains(
            "terraform_data.a (local-exec): local-exec: Executing: Suppressed by quiet=true"
        ),
        "{out}"
    );
    assert!(
        out.contains("terraform_data.a (local-exec): shown"),
        "{out}"
    );
    assert!(!out.contains("echo \\\"$X\\\""), "{out}");
    assert_eq!(p.file("sub/got").trim(), "from-env");
    assert!(p.file("sub/where").trim().ends_with("/sub"));
    // Sensitive: every line replaced, its Executing line too (three, as OpenTofu).
    let suppressed =
        "terraform_data.s (local-exec): (output suppressed due to sensitive value in config)";
    assert_eq!(out.matches(suppressed).count(), 3, "{out}");
    assert!(!out.contains("hunter2"), "{out}");
}
both!(
    arguments,
    test_local_exec_arguments_and_suppression_sqlite,
    test_local_exec_arguments_and_suppression_postgres
);

fn failure(db: &Db) {
    let p = Project::new(
        db,
        r#"
resource "terraform_data" "f" {
  provisioner "local-exec" {
    command = "echo failing; exit 3"
  }
}
resource "terraform_data" "c" {
  provisioner "local-exec" {
    command    = "exit 4"
    on_failure = continue
  }
}
resource "terraform_data" "after" {
  input = terraform_data.f.id
}
"#,
    );
    let out = fails(p.apply(&[]));
    assert!(
        out.contains("local-exec provisioner error: Error running command 'echo failing; exit 3': exit status 3. Output: failing"),
        "{out}"
    );
    // Kept, tainted (never lost); its dependent never ran; `continue` went on.
    assert_eq!(
        p.statuses(),
        ["terraform_data.c created", "terraform_data.f tainted"]
    );
    assert!(out.contains("on_failure = continue"), "{out}");
    let plan = ok(p.run(&["plan"], &[]));
    assert!(
        plan.contains("terraform_data.f is tainted, so it must be replaced"),
        "{plan}"
    );
    assert!(
        plan.contains("-/+ resource \"terraform_data\" \"f\""),
        "{plan}"
    );
}
both!(
    failure,
    test_failed_provisioner_taints_sqlite,
    test_failed_provisioner_taints_postgres
);

/// The lock lease of the kill tests (debug `OXID_TEST_LOCK_TTL_SECS`): a dead holder on this
/// host is reaped once its locks missed a renewal, three tenths of it (#122).
const LOCK_TTL: (&str, &str) = ("OXID_TEST_LOCK_TTL_SECS", "10");

/// Until the killed command's locks missed a renewal (3 s), so the next command reaps them.
fn wait_for_reaping() {
    std::thread::sleep(std::time::Duration::from_millis(3500));
}

/// A kill after the create, before its provisioners: the row is tainted, and the next apply
/// replaces it and runs them.
fn killed(db: &Db) {
    let p = Project::new(
        db,
        r#"
resource "terraform_data" "a" {
  provisioner "local-exec" {
    command = "echo ran >> log"
  }
}
"#,
    );
    let fault = [
        (
            "OXID_TEST_FAULT",
            "kill-before-provisioners:terraform_data.a",
        ),
        LOCK_TTL,
    ];
    let o = p.apply(&fault);
    assert!(!o.status.success(), "{}", text(&o));
    assert_eq!(p.file("log"), "");
    wait_for_reaping();
    // The next run reclaims the killed run's locks.
    assert_eq!(p.statuses(), ["terraform_data.a tainted"]);
    let out = ok(p.apply(&[LOCK_TTL]));
    assert!(out.contains("tainted"), "{out}");
    assert_eq!(p.file("log"), "ran\n");
    assert_eq!(p.statuses(), ["terraform_data.a created"]);
}
both!(
    killed,
    test_kill_before_provisioners_leaves_tainted_row_sqlite,
    test_kill_before_provisioners_leaves_tainted_row_postgres
);

/// create_before_destroy: a kill between the two writes leaves the old object's
/// `replace-destroy` op open; a failing provisioner keeps the old object as `deposed`.
fn cbd(db: &Db) {
    let config = |v: &str, cmd: &str| {
        format!(
            r#"
resource "terraform_data" "a" {{
  triggers_replace = "{v}"
  lifecycle {{ create_before_destroy = true }}
  provisioner "local-exec" {{
    command = "{cmd}"
  }}
}}
"#
        )
    };
    let p = Project::new(db, &config("1", "true"));
    ok(p.apply(&[]));
    let id = |p: &Project| {
        let row = p.query("SELECT attributes_json FROM resources");
        let state: serde_json::Value = serde_json::from_str(&row[0]).unwrap();
        state["id"].as_str().unwrap().to_string()
    };
    let old = id(&p);
    p.write(&config("2", "true"));
    let fault = [
        (
            "OXID_TEST_FAULT",
            "kill-before-provisioners:terraform_data.a",
        ),
        LOCK_TTL,
    ];
    assert!(!p.apply(&fault).status.success());
    wait_for_reaping();
    // Nothing leaks: the new object is tainted in state, the old object's op is open, and
    // the next plan lists it with its id, and is refused: the address is quarantined.
    assert_eq!(p.statuses(), ["terraform_data.a tainted"]);
    assert_ne!(id(&p), old);
    assert_eq!(
        p.query("SELECT action FROM pending_ops"),
        ["replace-destroy"]
    );
    let o = p.run(&["plan"], &[LOCK_TTL]);
    let plan = text(&o);
    assert!(
        plan.contains("(replace-destroy") && plan.contains(&old),
        "{plan}"
    );
    assert!(
        !o.status.success() && plan.contains("Refusing to change terraform_data.a"),
        "{plan}"
    );

    // A fresh database: the open op above quarantines the address in this one.
    let fresh = match db {
        Db::Sqlite => Db::Sqlite,
        Db::Pg { url, .. } => Db::Pg {
            url: url.clone(),
            schema: format!("oxid_t_{}", uuid::Uuid::new_v4().simple()),
        },
    };
    let p = Project::new(&fresh, &config("1", "true"));
    ok(p.apply(&[]));
    p.write(&config("2", "exit 1"));
    let out = fails(p.apply(&[]));
    assert!(out.contains("must be removed manually"), "{out}");
    let deposed = p.query("SELECT address FROM resource_history WHERE action = 'deposed'");
    assert_eq!(deposed, ["terraform_data.a"], "{out}");
    assert_eq!(p.statuses(), ["terraform_data.a tainted"]);
}
both!(
    cbd,
    test_cbd_provisioner_kill_and_failure_sqlite,
    test_cbd_provisioner_kill_and_failure_postgres
);

/// The child's environment: no collector headers and none of oxid's secrets (the database URL,
/// `OXID_STATE_*`, `OXID_*PASSWORD*`); `PG*` kept. A nested `oxid output -json` reads this
/// workspace when the provisioner names the database URL in its own `environment`.
fn environment(db: &Db) {
    let url = db
        .env()
        .into_iter()
        .find(|(k, _)| *k == "OXID_DATABASE_URL")
        .map(|(_, v)| v);
    let pg = url.is_some();
    let config = |v: &str| {
        let url = match pg {
            true => ", OXID_DATABASE_URL = var.db_url",
            false => "",
        };
        format!(
            r#"
variable "bin" {{ type = string }}
variable "db_url" {{
  type      = string
  default   = ""
  sensitive = true
}}
resource "terraform_data" "a" {{
  triggers_replace = "{v}"
  provisioner "local-exec" {{
    command     = "env > env.txt; \"$OXID\" -c . -w .oxid output -json > nested.json"
    environment = {{ OXID = var.bin{url} }}
  }}
}}
output "o" {{ value = "kept-{v}" }}
"#
        )
    };
    let bin = env!("CARGO_BIN_EXE_oxid");
    let url = url.unwrap_or_default();
    let env = [
        ("TF_VAR_bin", bin),
        ("TF_VAR_db_url", url.as_str()),
        (
            "OTEL_EXPORTER_OTLP_HEADERS",
            "authorization=collector-secret",
        ),
        ("OXID_STATE_ENCRYPTION_KEY", "state-key-secret"),
        ("OXID_WRITER_PASSWORD", "writer-secret"),
        ("OXID_QUERY_DATABASE_URL", "postgres://query-secret@h/db"),
        ("PGAPPNAME", "pg-vars-kept"),
    ];
    let p = Project::new(db, &config("1"));
    ok(p.apply(&env));
    p.write(&config("2"));
    ok(p.apply(&env));
    let child = p.file("env.txt");
    for secret in [
        "collector-secret",
        "state-key-secret",
        "writer-secret",
        "query-secret",
    ] {
        assert!(!child.contains(secret), "{secret}: {child}");
    }
    assert!(child.contains("TF_APPEND_USER_AGENT="), "{child}");
    assert!(child.contains("PGAPPNAME=pg-vars-kept"), "{child}");
    // The database URL only where the provisioner names it.
    assert_eq!(child.contains("OXID_DATABASE_URL="), pg, "{child}");
    let nested: serde_json::Value = serde_json::from_str(&p.file("nested.json")).unwrap();
    assert_eq!(nested["o"]["value"], "kept-1", "{nested}");
}
both!(
    environment,
    test_local_exec_environment_sqlite,
    test_local_exec_environment_postgres
);

/// Ctrl-C kills the running command (its process group) and stops the run.
#[test]
fn test_interrupt_kills_the_command() {
    let p = Project::new(
        &Db::Sqlite,
        r#"
resource "terraform_data" "a" {
  provisioner "local-exec" {
    command = "echo $$ > pid; exec sleep 60"
  }
}
"#,
    );
    let mut child = p
        .cmd(&["apply", "-auto-approve"], &[])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let start = std::time::Instant::now();
    while p.file("pid").trim().is_empty() {
        assert!(start.elapsed().as_secs() < 60, "the command never started");
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let pid = p.file("pid").trim().to_string();
    Command::new("kill")
        .args(["-INT", &child.id().to_string()])
        .status()
        .unwrap();
    let status = child.wait().unwrap();
    assert!(!status.success());
    assert!(
        start.elapsed().as_secs() < 50,
        "oxid waited for the command"
    );
    let alive = Command::new("kill").args(["-0", &pid]).status().unwrap();
    assert!(!alive.success(), "the command {pid} still runs");
}

// ─── Destroy time ────────────────────────────────────────────────────────────

const DESTROY_LOG: &str = r#"
  provisioner "local-exec" {
    when    = destroy
    command = "echo ${self.input} >> destroyed"
  }
"#;

/// Destroy-time provisioners on `oxid destroy`, on an orphan whose block remains (count
/// dropped, for_each key dropped, enabled false), on a plain replace's destroy half; not on a
/// create_before_destroy's old object, a tainted object or a block removed (as tofu).
fn destroy_time(db: &Db) {
    let config = |n: u8, keys: &str, on: bool, v: &str| {
        format!(
            r#"
resource "terraform_data" "c" {{
  count = {n}
  input = "c${{count.index}}"
{DESTROY_LOG}}}
resource "terraform_data" "e" {{
  for_each = toset([{keys}])
  input    = "e-${{each.key}}"
{DESTROY_LOG}}}
resource "terraform_data" "d" {{
  input = "d"
  lifecycle {{ enabled = {on} }}
{DESTROY_LOG}}}
resource "terraform_data" "r" {{
  input            = "r-{v}"
  triggers_replace = "{v}"
{DESTROY_LOG}}}
resource "terraform_data" "cbd" {{
  input            = "cbd-{v}"
  triggers_replace = "{v}"
  lifecycle {{ create_before_destroy = true }}
{DESTROY_LOG}}}
"#
        )
    };
    let p = Project::new(db, &config(2, r#""x", "y""#, true, "1"));
    ok(p.apply(&[]));
    assert_eq!(p.file("destroyed"), "");
    p.write(&config(1, r#""x""#, false, "2"));
    let out = ok(p.apply(&[]));
    let mut got: Vec<String> = p.file("destroyed").lines().map(String::from).collect();
    got.sort();
    assert_eq!(got, ["c1", "d", "e-y", "r-1"], "{out}");

    // `oxid destroy` runs them; a removed block's run none.
    std::fs::remove_file(p.path().join("destroyed")).unwrap();
    ok(p.run(&["destroy", "-auto-approve"], &[]));
    let mut got: Vec<String> = p.file("destroyed").lines().map(String::from).collect();
    got.sort();
    assert_eq!(got, ["c0", "cbd-2", "e-x", "r-2"]);
}
both!(
    destroy_time,
    test_destroy_time_provisioners_sqlite,
    test_destroy_time_provisioners_postgres
);

/// A removed block's destroy-time provisioners run; a block removed without one runs none;
/// a failing one keeps the row.
fn removed_blocks(db: &Db) {
    let p = Project::new(
        db,
        &format!(
            r#"
resource "terraform_data" "a" {{
  input = "a"
{DESTROY_LOG}}}
resource "terraform_data" "b" {{
  input = "b"
{DESTROY_LOG}}}
{FAILING}
"#
        ),
    );
    ok(p.apply(&[]));
    p.write(&format!(
        r#"
removed {{
  from = terraform_data.a
  lifecycle {{ destroy = true }}
  provisioner "local-exec" {{
    when    = destroy
    command = "echo removed-${{self.input}} >> destroyed"
  }}
}}
{FAILING}
"#
    ));
    // `f`'s replacement: its destroy half fails, so its row stays and no new one is made.
    let f = "SELECT attributes_json FROM resources WHERE address = 'terraform_data.f'";
    let before = p.query(f);
    let out = fails(p.apply(&[("TF_VAR_v", "2")]));
    assert_eq!(p.file("destroyed"), "removed-a\n", "{out}");
    assert_eq!(p.statuses(), ["terraform_data.f created"], "{out}");
    assert_eq!(p.query(f), before, "the old object is kept");
}
both!(
    removed_blocks,
    test_removed_block_provisioners_sqlite,
    test_removed_block_provisioners_postgres
);

const FAILING: &str = r#"
variable "v" { default = "1" }
resource "terraform_data" "f" {
  triggers_replace = var.v
  provisioner "local-exec" {
    when    = destroy
    command = "exit 2"
  }
}
"#;

// ─── Lazy refusal (3.3): WinRM connections ───────────────────────────────────

fn refusals(db: &Db) {
    // Never executed: plans and applies.
    let p = Project::new(
        db,
        r#"
resource "terraform_data" "z" {
  count = 0
  provisioner "remote-exec" {
    inline = ["true"]
    connection {
      type = "winrm"
      host = "x"
    }
  }
}
resource "terraform_data" "a" {}
"#,
    );
    ok(p.apply(&[]));
    // In state and unchanged: no refusal.
    p.write(
        r#"
resource "terraform_data" "a" {
  provisioner "remote-exec" {
    inline = ["true"]
    connection {
      type = "winrm"
      host = "x"
    }
  }
}
"#,
    );
    ok(p.run(&["plan"], &[]));
    // A create: refused, nothing changed.
    p.write(
        r#"
resource "terraform_data" "a" {}
resource "terraform_data" "b" {
  connection {
    type = "winrm"
    host = "x"
  }
  provisioner "file" {
    source      = "x"
    destination = "y"
  }
}
resource "terraform_data" "c" {
  count = 2
  connection {
    type = "winrm"
    host = "x"
  }
  provisioner "remote-exec" {
    when   = destroy
    inline = ["true"]
  }
}
"#,
    );
    let out = fails(p.apply(&[]));
    assert!(
        out.contains("terraform_data.b: provisioner \"file\""),
        "{out}"
    );
    assert_eq!(p.statuses(), ["terraform_data.a created"]);

    // A destroy-time remote-exec: refused when count drops, by plan -destroy and by destroy.
    p.write(
        r#"
resource "terraform_data" "a" {}
resource "terraform_data" "c" {
  count = 2
  connection {
    type = "winrm"
    host = "x"
  }
  provisioner "remote-exec" {
    when   = destroy
    inline = ["true"]
  }
}
"#,
    );
    // Not refused: nothing deletes `c` yet (the create has no create-time construct).
    ok(p.apply(&[]));
    p.write(
        r#"
resource "terraform_data" "a" {}
resource "terraform_data" "c" {
  count = 1
  connection {
    type = "winrm"
    host = "x"
  }
  provisioner "remote-exec" {
    when   = destroy
    inline = ["true"]
  }
}
"#,
    );
    let out = fails(p.run(&["plan"], &[]));
    assert!(
        out.contains("terraform_data.c[1]: provisioner \"remote-exec\" (WinRM) (when = destroy)"),
        "{out}"
    );
    let out = fails(p.run(&["plan", "-destroy"], &[]));
    assert!(out.contains("terraform_data.c[0]"), "{out}");
    let out = fails(p.run(&["destroy", "-auto-approve"], &[]));
    assert!(out.contains("remote-exec"), "{out}");
    assert_eq!(p.statuses().len(), 3, "nothing deleted");
    // Its block removed: the delete plans, the provisioner skipped (as OpenTofu).
    p.write(r#"resource "terraform_data" "a" {}"#);
    ok(p.apply(&[]));
    assert_eq!(p.statuses().len(), 1);
}
both!(
    refusals,
    test_unsupported_provisioners_refused_lazily_sqlite,
    test_unsupported_provisioners_refused_lazily_postgres
);

/// A `removed` block holding a `remote-exec` over WinRM: refused at plan and by `oxid destroy`.
fn removed_refusal(db: &Db) {
    let p = Project::new(db, r#"resource "terraform_data" "a" {}"#);
    ok(p.apply(&[]));
    p.write(
        r#"
removed {
  from = terraform_data.a
  lifecycle { destroy = true }
  provisioner "remote-exec" {
    when   = destroy
    inline = ["true"]
    connection {
      type = "winrm"
      host = "x"
    }
  }
}
"#,
    );
    let out = fails(p.run(&["plan"], &[]));
    assert!(
        out.contains("terraform_data.a: provisioner \"remote-exec\""),
        "{out}"
    );
    let out = fails(p.run(&["destroy", "-auto-approve"], &[]));
    assert!(out.contains("remote-exec"), "{out}");
    assert_eq!(p.statuses().len(), 1);
}
both!(
    removed_refusal,
    test_removed_block_remote_exec_refused_sqlite,
    test_removed_block_remote_exec_refused_postgres
);

/// The second write (after the provisioners) fails: the row stays tainted, and the errored file
/// holds the object as created, which `oxid state recover` saves.
fn second_write_fails(db: &Db) {
    let p = Project::new(
        db,
        r#"
resource "terraform_data" "a" {
  provisioner "local-exec" {
    command = "true"
  }
}
"#,
    );
    let fault = [("OXID_TEST_FAULT", "fail-save:untaint:terraform_data.a")];
    let out = fails(p.apply(&fault));
    assert_eq!(p.statuses(), ["terraform_data.a tainted"], "{out}");
    let errored: Vec<_> = (std::fs::read_dir(p.path().join(".oxid")).unwrap().flatten())
        .map(|e| e.path())
        .filter(|f| {
            f.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("errored-")
        })
        .collect();
    assert_eq!(errored.len(), 1, "{out}");
    let text = std::fs::read_to_string(&errored[0]).unwrap();
    let file: serde_json::Value = serde_json::from_str(&text).unwrap();
    let object = &file["objects"][0];
    assert_eq!(object["write"], "upsert", "{text}");
    assert_eq!(object["status"], "created", "{text}");
    assert_eq!(object["action"], "untaint", "{text}");
    let path = errored[0].display().to_string();
    ok(p.run(&["state", "recover", &path], &[]));
    // `state recover` compares the status too: the object recovered as created is saved over
    // its tainted row (same attributes), so the next plan does not replace it.
    assert_eq!(p.statuses(), ["terraform_data.a created"]);
    let plan = ok(p.run(&["plan"], &[]));
    assert!(!plan.contains("is tainted"), "{plan}");
}
both!(
    second_write_fails,
    test_second_write_failure_is_recoverable_sqlite,
    test_second_write_failure_is_recoverable_postgres
);
