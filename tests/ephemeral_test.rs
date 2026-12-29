//! Ephemeral variables and outputs at their sinks (design 0007, 4.1): what OpenTofu refuses
//! is refused, what it allows runs, and no ephemeral value reaches state, a plan file, plan
//! JSON, the errored file or history, also when a planted bug lets one through. Through the
//! CLI with `terraform_data` (built in), on SQLite and, with `OXID_TEST_PG_URL`, PostgreSQL.
//! Refusal texts are OpenTofu 1.11.5's for the same configurations. The `local-exec` commands
//! are for `/bin/sh -c`, or `cmd /C` on Windows (its default interpreter there).

#[cfg(feature = "postgres")]
mod common;

use std::path::Path;
use std::process::{Command, Output, Stdio};

/// What no state, plan or file may hold.
const SECRET: &str = "EPHEMERAL-c0ffee-canary-value";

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

    /// Every byte of the state: the SQLite files, or every table of the schema as text.
    fn dump(&self, dir: &Path) -> Vec<u8> {
        match self {
            Db::Sqlite => {
                let mut all = Vec::new();
                for e in std::fs::read_dir(dir.join(".oxid")).unwrap().flatten() {
                    if e.file_name().to_string_lossy().starts_with("oxid.db") {
                        // The plan key directory (`oxid.db.plan-keys`) holds no state.
                        if e.path().is_file() {
                            all.extend(std::fs::read(e.path()).unwrap());
                        }
                    }
                }
                all
            }
            #[cfg(feature = "postgres")]
            Db::Pg { url, schema } => pg(async {
                let pool = sqlx::PgPool::connect(url).await.unwrap();
                let tables: Vec<String> = sqlx::query_scalar(
                    "SELECT table_name::text FROM information_schema.tables
                     WHERE table_schema = $1 AND table_type = 'BASE TABLE'",
                )
                .bind(schema)
                .fetch_all(&pool)
                .await
                .unwrap();
                let mut all = Vec::new();
                for t in tables {
                    let rows: Vec<String> =
                        sqlx::query_scalar(&format!("SELECT t::text FROM {schema}.\"{t}\" t"))
                            .fetch_all(&pool)
                            .await
                            .unwrap();
                    for r in rows {
                        all.extend(r.into_bytes());
                    }
                }
                all
            }),
        }
    }
}

#[cfg(feature = "postgres")]
fn pg<T>(f: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

#[cfg(feature = "postgres")]
impl Drop for Db {
    fn drop(&mut self) {
        if let Db::Pg { url, schema } = self {
            let (url, schema) = (url.clone(), schema.clone());
            pg(async move {
                if let Ok(pool) = sqlx::PgPool::connect(&url).await {
                    let _ = sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
                        .execute(&pool)
                        .await;
                }
            });
        }
    }
}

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

fn project(db: &Db, config: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), config).unwrap();
    ok(oxid(db, dir.path(), &["init"], &[]));
    dir
}

fn oxid(db: &Db, dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .env_remove("OXID_DATABASE_SCHEMA")
        .env_remove("OXID_TEST_FAULT")
        .env_remove("CLAUDECODE")
        .env_remove("AI_AGENT")
        .envs(db.env())
        .stdin(Stdio::null());
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd.output().unwrap()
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
fn clean(name: &str, bytes: &[u8]) {
    let found = bytes.windows(SECRET.len()).any(|w| w == SECRET.as_bytes());
    assert!(!found, "the ephemeral value is in {name}");
}

fn errored_files(dir: &Path) -> Vec<std::path::PathBuf> {
    (std::fs::read_dir(dir.join(".oxid")).unwrap().flatten())
        .map(|e| e.path())
        .filter(|p| {
            let n = p.file_name().unwrap().to_string_lossy();
            n.starts_with("errored-") && n.ends_with(".json")
        })
        .collect()
}

const VARIABLE: &str = r#"
variable "e" {
  type      = string
  ephemeral = true
}
"#;

/// `n`'s command: `E` is the value in `want`, printed. On Windows without quotes: `cmd /C` does
/// not undo the escaping Rust gives quotes in an argument.
const MATCHES_WANT: &str = if cfg!(windows) {
    "findstr /x /c:%E% want >nul && echo %E%"
} else {
    r#"test \"$E\" = \"$(cat want)\" && echo \"$E\""#
};

/// `PW` is set and not empty.
const HAS_PW: &str = if cfg!(windows) {
    "if not defined PW exit 1"
} else {
    r#"test -n \"$PW\""#
};

fn var() -> String {
    format!("e={SECRET}")
}

/// Where OpenTofu allows one: `count`, `ephemeralasnull`, a `local-exec`; nothing stored.
#[cfg_attr(not(unix), allow(dead_code))]
fn allowed(db: &Db) {
    let dir = project(
        db,
        &format!(
            r#"{VARIABLE}
resource "terraform_data" "n" {{
  count = length(var.e) > 0 ? 1 : 0
  input = ephemeralasnull(var.e)
  provisioner "local-exec" {{
    command     = "{MATCHES_WANT}"
    environment = {{ E = var.e }}
  }}
}}
output "plain" {{ value = "p" }}
"#
        ),
    );
    let d = dir.path();
    // A line for findstr; `$(cat want)` drops the newline.
    std::fs::write(d.join("want"), format!("{SECRET}\n")).unwrap();
    let v = var();
    let plan = ok(oxid(db, d, &["plan", "-out", "p.bin", "-var", &v], &[]));
    clean("the plan", plan.as_bytes());
    clean("the plan file", &std::fs::read(d.join("p.bin")).unwrap());
    let json = ok(oxid(db, d, &["show", "-json", "p.bin"], &[]));
    clean("plan JSON", json.as_bytes());
    // A given ephemeral value is not in plan JSON's variables.
    let shown: serde_json::Value = serde_json::from_str(json.trim()).unwrap();
    assert!(shown["variables"].get("e").is_none(), "{json}");
    let out = ok(oxid(db, d, &["apply", "-auto-approve", "-var", &v], &[]));
    // Its Executing line and output: each replaced.
    let suppressed =
        "terraform_data.n[0] (local-exec): (output suppressed due to ephemeral value in config)";
    assert_eq!(out.matches(suppressed).count(), 2, "{out}");
    clean("the apply output", out.as_bytes());
    let replan = ok(oxid(db, d, &["plan", "-var", &v], &[]));
    assert!(replan.contains("No changes."), "{replan}");
    clean("the state", &db.dump(d));
}
// Unix only for now: its `cmd /C` local-exec port fails on Windows CI (tests/WINDOWS.md).
#[cfg(unix)]
both!(
    allowed,
    test_ephemeral_allowed_sinks_sqlite,
    test_ephemeral_allowed_sinks_postgres
);

/// A defaulted ephemeral variable keeps its default in plan JSON, as `tofu show -json`.
fn defaulted(db: &Db) {
    let dir = project(
        db,
        r#"
variable "d" {
  type      = string
  ephemeral = true
  default   = "declared-default-value"
}
resource "terraform_data" "a" {
  provisioner "local-exec" {
    command     = "exit 0"
    environment = { D = var.d }
  }
}
"#,
    );
    let d = dir.path();
    ok(oxid(db, d, &["plan", "-out", "p.bin"], &[]));
    let json = ok(oxid(db, d, &["show", "-json", "p.bin"], &[]));
    let shown: serde_json::Value = serde_json::from_str(json.trim()).unwrap();
    assert_eq!(shown["variables"]["d"]["value"], "declared-default-value");
    ok(oxid(db, d, &["apply", "-auto-approve"], &[]));
}
both!(
    defaulted,
    test_ephemeral_default_in_plan_json_sqlite,
    test_ephemeral_default_in_plan_json_postgres
);

/// Where OpenTofu refuses one: a resource argument, a data source, a root output; nothing
/// changed.
fn refused(db: &Db) {
    let cases = [
        (
            r#"resource "terraform_data" "a" { input = var.e }"#,
            "terraform_data.a: Ephemeral value used in non-ephemeral context: Attribute \".input\" is referencing an ephemeral value but ephemeral values can be referenced only by other ephemeral attributes or by write-only ones.",
        ),
        (
            r#"resource "terraform_data" "a" { triggers_replace = { k = [var.e] } }"#,
            "Attribute \".triggers_replace.k[0]\"",
        ),
        (
            r#"output "o" { value = var.e }"#,
            "output \"o\": Output does not allow ephemeral value: The value that was generated for the output is ephemeral, but it is not configured to allow one.",
        ),
        (
            r#"resource "terraform_data" "a" { input = terraform.applying }"#,
            "Attribute \".input\" is referencing an ephemeral value",
        ),
        (
            "locals {\n  k = \"${var.e}\"\n}\nresource \"terraform_data\" \"a\" {\n  input = { (local.k) = 1 }\n}",
            "Attribute \".input\" is referencing an ephemeral value",
        ),
        (
            "resource \"terraform_data\" \"a\" {\n  for_each = toset([var.e])\n  input = each.key\n}",
            "Invalid for_each argument",
        ),
        (
            "data \"terraform_remote_state\" \"r\" {\n  backend = \"local\"\n  config = { path = var.e }\n}",
            "data.terraform_remote_state.r: Ephemeral value used in non-ephemeral context",
        ),
    ];
    for (config, error) in cases {
        let dir = project(db, &format!("{VARIABLE}\n{config}\n"));
        let d = dir.path();
        let out = fails(oxid(
            db,
            d,
            &["apply", "-auto-approve", "-var", &var()],
            &[],
        ));
        assert!(out.contains(error), "{config}:\n{out}");
        clean("the output", out.as_bytes());
        clean("the state", &db.dump(d));
        let rows = ok(oxid(db, d, &["state", "list"], &[]));
        assert!(
            !rows.lines().any(|l| l.trim().starts_with("terraform_data")),
            "{rows}"
        );
    }
}
both!(
    refused,
    test_ephemeral_forbidden_sinks_refused_sqlite,
    test_ephemeral_forbidden_sinks_refused_postgres
);

/// A planted bug skips the sink check: the scan before the provider call refuses the change,
/// with nothing sent, no row and no errored file.
fn pre_apply_scan(db: &Db) {
    let dir = project(
        db,
        &format!("{VARIABLE}\nresource \"terraform_data\" \"a\" {{ input = var.e }}\n"),
    );
    let d = dir.path();
    let fault = [("OXID_TEST_FAULT", "skip-ephemeral-check:terraform_data.a")];
    let out = fails(oxid(
        db,
        d,
        &["apply", "-auto-approve", "-var", &var()],
        &fault,
    ));
    assert!(
        out.contains("refused before the provider was called"),
        "{out}"
    );
    clean("the output", out.as_bytes());
    clean("the state", &db.dump(d));
    assert!(errored_files(d).is_empty());
    let rows = ok(oxid(db, d, &["state", "list"], &[]));
    assert!(
        !rows.lines().any(|l| l.trim().starts_with("terraform_data")),
        "{rows}"
    );
}
both!(
    pre_apply_scan,
    test_ephemeral_pre_apply_scan_sqlite,
    test_ephemeral_pre_apply_scan_postgres
);

/// A provider answer holding the value, after the provider made the object: saved, as OpenTofu
/// saves what a provider returns. Refusing the commit then (0.10) would leave the object out of
/// state; the ephemeral value is kept out by its marks before the provider is called.
fn provider_answer(db: &Db) {
    let dir = project(
        db,
        &format!(
            r#"{VARIABLE}
resource "terraform_data" "a" {{
  provisioner "local-exec" {{
    command     = "exit 0"
    environment = {{ E = var.e }}
  }}
}}
"#
        ),
    );
    let d = dir.path();
    let fault = [("OXID_TEST_FAULT", "ephemeral-answer:terraform_data.a")];
    ok(oxid(
        db,
        d,
        &["apply", "-auto-approve", "-var", &var()],
        &fault,
    ));
    assert!(errored_files(d).is_empty());
    let rows = ok(oxid(db, d, &["state", "list"], &[]));
    assert!(rows.contains("terraform_data.a"), "{rows}");
}
both!(
    provider_answer,
    test_ephemeral_provider_answer_saved_sqlite,
    test_ephemeral_provider_answer_saved_postgres
);

/// A stored value passed into a child module's ephemeral variable (the rds `password_wo =
/// random_password.p.result` shape) stays stored where it comes from: nothing is refused.
fn stored_into_ephemeral_child(db: &Db) {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::create_dir(d.join("m")).unwrap();
    std::fs::write(
        d.join("m/main.tf"),
        format!(
            r#"
variable "pw" {{
  type      = string
  ephemeral = true
}}
resource "terraform_data" "user" {{
  provisioner "local-exec" {{
    command     = "{HAS_PW}"
    environment = {{ PW = var.pw }}
  }}
}}
"#
        ),
    )
    .unwrap();
    std::fs::write(
        d.join("main.tf"),
        r#"
resource "terraform_data" "src" {
  input = "a-stored-not-ephemeral-value"
}
module "m" {
  source = "./m"
  pw     = terraform_data.src.output
}
"#,
    )
    .unwrap();
    ok(oxid(db, d, &["init"], &[]));
    ok(oxid(db, d, &["apply", "-auto-approve"], &[]));
    ok(oxid(db, d, &["plan", "-out", "p.bin"], &[]));
    let out = ok(oxid(db, d, &["apply", "p.bin"], &[]));
    assert!(!out.contains("ephemeral value would be written"), "{out}");
}
both!(
    stored_into_ephemeral_child,
    test_stored_value_into_ephemeral_child_sqlite,
    test_stored_value_into_ephemeral_child_postgres
);
