//! 0.11.2 security hardening, second part: module, git and SSH edge cases, agent mode, key
//! succession, bounded queries and traversals. CLI tests run `oxid` in a temporary directory on
//! SQLite and, with `OXID_TEST_PG_URL`, in their own PostgreSQL schema.

mod common;
#[path = "common/project.rs"]
mod project;

use std::path::Path;
use std::process::{Command, Output, Stdio};

fn oxid(dir: &Path, args: &[&str], env: &[(&str, String)]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env("OXID_AGENT_DETECT", "0")
        .env_remove("OXID_AGENT_ID")
        .env_remove("OXID_DATABASE_URL")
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

/// #167: a diamond of local module calls (each module calling the next twice) is refused by
/// the call cap when it is loaded, before it doubles 30 times.
#[test]
fn local_module_diamond_is_capped() {
    let dir = tempfile::tempdir().unwrap();
    let call = |next: &str| {
        format!(
            "module \"a\" {{\n  source = \"{next}\"\n}}\nmodule \"b\" {{\n  source = \"{next}\"\n}}\n"
        )
    };
    std::fs::write(dir.path().join("main.tf"), call("./m1")).unwrap();
    for i in 1..30 {
        let m = dir.path().join(format!("m{i}"));
        std::fs::create_dir(&m).unwrap();
        std::fs::write(m.join("main.tf"), call(&format!("../m{}", i + 1))).unwrap();
    }
    std::fs::create_dir(dir.path().join("m30")).unwrap();
    std::fs::write(dir.path().join("m30/main.tf"), "").unwrap();
    let started = std::time::Instant::now();
    let e = oxid::config::loader::load_workspace(dir.path()).expect_err("loaded 2^30 calls");
    assert!(
        format!("{e:#}").contains("calls more than 10000 modules"),
        "{e:#}"
    );
    assert!(started.elapsed() < std::time::Duration::from_secs(30));
}

/// #179: `.`, `..` and names with `:` are refused as new workspace names (`..` would read the
/// default workspace's local state, `C:` is a drive on Windows).
#[test]
fn dot_and_colon_workspace_names_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), "").unwrap();
    let o = oxid(dir.path(), &["init"], &[]);
    assert!(o.status.success(), "{}", text(&o));
    for name in [".", "..", "C:", "a:b"] {
        let o = oxid(dir.path(), &["workspace", "new", name], &[]);
        assert!(!o.status.success(), "{name}: {}", text(&o));
        assert!(text(&o).contains("is not allowed"), "{name}: {}", text(&o));
        let o = oxid(
            dir.path(),
            &["workspace", "select", "-or-create", name],
            &[],
        );
        assert!(!o.status.success(), "{name}: {}", text(&o));
    }
    let o = oxid(dir.path(), &["workspace", "new", "a.b"], &[]);
    assert!(o.status.success(), "{}", text(&o));
}

/// #172: the copy kept before the 0.11 upgrade is created new: a symlink planted at its path is
/// not followed, so the file it names is not overwritten with the state.
#[cfg(unix)]
#[test]
fn pre_011_copy_does_not_follow_a_symlink() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), "").unwrap();
    std::fs::create_dir(dir.path().join(".oxid")).unwrap();
    std::fs::copy(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/upgrade/oxid-0.10.0.db"
        ),
        dir.path().join(".oxid/oxid.db"),
    )
    .unwrap();
    let victim = dir.path().join("victim");
    std::fs::write(&victim, "untouched").unwrap();
    std::os::unix::fs::symlink(&victim, dir.path().join(".oxid/oxid.db.pre-0.11")).unwrap();
    let o = oxid(dir.path(), &["state", "list"], &[]);
    assert!(o.status.success(), "{}", text(&o));
    assert_eq!(std::fs::read_to_string(&victim).unwrap(), "untouched");
    assert!(text(&o).contains("is not a regular file"), "{}", text(&o));
}

/// #172: selecting a workspace writes `.workspace` whole and owner-only.
#[cfg(unix)]
#[test]
fn workspace_selection_file_is_private() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), "").unwrap();
    assert!(oxid(dir.path(), &["init"], &[]).status.success());
    let o = oxid(dir.path(), &["workspace", "new", "dev"], &[]);
    assert!(o.status.success(), "{}", text(&o));
    let f = dir.path().join(".oxid/.workspace");
    assert_eq!(std::fs::read_to_string(&f).unwrap(), "dev");
    let mode = std::fs::metadata(&f).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);
}

/// #169: the pg state reader verifies a remote server's certificate unless `sslmode` is set,
/// and keeps lib/pq's `require` for a local one.
#[cfg(feature = "postgres")]
#[test]
fn pg_reader_verifies_remote_servers_by_default() {
    use sqlx::postgres::PgSslMode;
    if std::env::var_os("PGSSLMODE").is_some() {
        return common::skip("PGSSLMODE is set");
    }
    let mode = |conn: &str| {
        let mut s = oxid::state::backends::Settings::new();
        s.insert("conn_str".into(), conn.into());
        let (o, _) = oxid::state::backends::pg::connect_options(&s).unwrap();
        o.get_ssl_mode()
    };
    assert!(matches!(
        mode("postgres://u@db.example.com/x"),
        PgSslMode::VerifyFull
    ));
    assert!(matches!(
        mode("postgres://u@10.0.0.5:5432/x"),
        PgSslMode::VerifyFull
    ));
    assert!(matches!(
        mode("postgres://u@127.0.0.1/x"),
        PgSslMode::Require
    ));
    assert!(matches!(
        mode("postgres://u@localhost/x"),
        PgSslMode::Require
    ));
    assert!(matches!(
        mode("postgres://u@db.example.com/x?sslmode=require"),
        PgSslMode::Require
    ));
    assert!(matches!(
        mode("postgres://u@db.example.com/x?sslmode=disable"),
        PgSslMode::Disable
    ));
}

/// #169: the http state reader warns when it would send a password over plain http:// to
/// another host, and not for https:// or this machine.
#[test]
fn http_reader_warns_about_plaintext_passwords() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("main.tf"),
        "terraform {\n  backend \"http\" {}\n}\n",
    )
    .unwrap();
    let run = |address: &str| {
        let env = [
            ("TF_HTTP_ADDRESS", address.to_string()),
            ("TF_HTTP_USERNAME", "u".to_string()),
            ("TF_HTTP_PASSWORD", "pw-secret".to_string()),
        ];
        text(&oxid(dir.path(), &["init"], &env))
    };
    let t = run("http://state.invalid/app");
    assert!(
        t.contains("the password is sent in plain text over http://"),
        "{t}"
    );
    assert!(!t.contains("pw-secret"), "{t}");
    let t = run("https://state.invalid/app");
    assert!(!t.contains("plain text over http://"), "{t}");
    let t = run("http://127.0.0.1:9/app");
    assert!(!t.contains("plain text over http://"), "{t}");
}

/// #175: a query that never ends (a recursive CTE without a stop) is interrupted at
/// OXID_QUERY_TIMEOUT on SQLite, and says so.
#[test]
fn sqlite_query_is_stopped_at_its_timeout() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), "").unwrap();
    assert!(oxid(dir.path(), &["init"], &[]).status.success());
    let started = std::time::Instant::now();
    let o = oxid(
        dir.path(),
        &[
            "query",
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) SELECT count(*) FROM r",
        ],
        &[("OXID_QUERY_TIMEOUT", "1s".into())],
    );
    assert!(!o.status.success(), "{}", text(&o));
    assert!(text(&o).contains("ran longer than"), "{}", text(&o));
    assert!(started.elapsed() < std::time::Duration::from_secs(20));
}

/// #175: a `local-exec` command's output is kept only in its last 64 KiB for the error (and
/// read in 64 KiB pieces): 8 MB on one line does not reach the error message whole.
#[cfg(unix)]
#[test]
fn local_exec_output_is_bounded() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("main.tf"),
        r#"
resource "terraform_data" "a" {
  provisioner "local-exec" {
    command = "head -c 8000000 /dev/zero | tr '\\0' a; echo; echo the-end; exit 3"
  }
}
"#,
    )
    .unwrap();
    assert!(oxid(dir.path(), &["init"], &[]).status.success());
    let o = oxid(dir.path(), &["apply", "-auto-approve"], &[]);
    let err = String::from_utf8_lossy(&o.stderr).into_owned();
    assert!(!o.status.success());
    assert!(
        err.contains("exit status 3"),
        "{}",
        &err[err.len().saturating_sub(2000)..]
    );
    assert!(err.contains("the-end"));
    assert!(err.len() < 1 << 20, "{} bytes of stderr", err.len());
}

/// #163: a traversal of 200000 steps (`local.u.b.b...`, about 400 KB) is refused when it is
/// parsed, at once, by `validate` and `plan`, instead of planning in quadratic time; 1024
/// steps (`.u` and 1023 `.b`) still plan.
#[test]
fn long_traversals_are_refused_at_parse_time() {
    let dir = tempfile::tempdir().unwrap();
    let config = |n: usize| {
        format!(
            "resource \"terraform_data\" \"x\" {{}}\nlocals {{\n  u = jsondecode(terraform_data.x.id)\n}}\n\
             resource \"terraform_data\" \"y\" {{\n  input = local.u{}\n}}\n",
            ".b".repeat(n)
        )
    };
    std::fs::write(dir.path().join("main.tf"), config(200_000)).unwrap();
    for args in [&["validate"][..], &["plan"]] {
        let started = std::time::Instant::now();
        let o = oxid(dir.path(), args, &[]);
        assert!(!o.status.success(), "{args:?}");
        assert!(
            text(&o).contains("more than 1024"),
            "{args:?}: {}",
            &text(&o)[..500.min(text(&o).len())]
        );
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "{args:?}"
        );
    }
    std::fs::write(dir.path().join("main.tf"), config(1023)).unwrap();
    assert!(oxid(dir.path(), &["init"], &[]).status.success());
    let o = oxid(dir.path(), &["plan"], &[]);
    assert!(
        o.status.success(),
        "{}",
        &text(&o)[..500.min(text(&o).len())]
    );
}

/// #104: one policy table refuses, in agent mode, each unsafe override and human-only command
/// with `approval_required`, before it changes anything.
#[test]
fn agent_mode_refuses_human_only_commands() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("main.tf"),
        "resource \"terraform_data\" \"a\" {}\n",
    )
    .unwrap();
    assert!(oxid(dir.path(), &["init"], &[]).status.success());
    let o = oxid(dir.path(), &["apply", "-auto-approve"], &[]);
    assert!(o.status.success(), "{}", text(&o));
    let agent = [("OXID_AGENT_ID", "bot-1".to_string())];
    for args in [
        &["-adopt-lineage", "plan"][..],
        &["-allow-empty-state", "plan"],
        &["-allow-shared-objects", "plan"],
        // A sync without a file runs in agent mode (into a mirror); from a file it does not.
        &["sync", "x.tfstate"],
        &["import", "tfstate", "x.tfstate"],
        &["workspace", "delete", "-force", "other"],
        &["state", "rm", "terraform_data.a"],
        &["state", "mv", "terraform_data.a", "terraform_data.b"],
        &["state", "unlock", "-run", "r1"],
        &["state", "pending", "clear", "terraform_data.a"],
        &["state", "export"],
        &["state", "export", "-unencrypted", "-out", "x.json"],
        &["state", "recover", "x.json"],
        &["state", "replace-provider", "-auto-approve", "a/b", "c/d"],
        &["state", "setup-roles", "-auto-approve"],
        &["state", "setup-query-role"],
        &["state", "grant-writer", "r", "-workspace", "*"],
        &["state", "revoke-writer", "r"],
    ] {
        let o = oxid(dir.path(), args, &agent);
        assert!(!o.status.success(), "{args:?}: {}", text(&o));
        assert!(
            text(&o).contains("is for a human to run"),
            "{args:?}: {}",
            text(&o)
        );
    }
    // Nothing changed: the resource is still there.
    let o = oxid(dir.path(), &["state", "list"], &agent);
    assert!(text(&o).contains("terraform_data.a"), "{}", text(&o));
    assert!(!dir.path().join("x.json").exists());
}

/// #104: OXID_AGENT_DETECT=0 with an agent runtime detected is recorded on the run.
#[test]
fn agent_detection_turned_off_is_recorded() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("main.tf"),
        "resource \"terraform_data\" \"a\" {}\n",
    )
    .unwrap();
    let env = [("CLAUDECODE", "1".to_string())];
    assert!(oxid(dir.path(), &["init"], &env).status.success());
    assert!(oxid(dir.path(), &["apply", "-auto-approve"], &env)
        .status
        .success());
    let o = oxid(
        dir.path(),
        &["query", "SELECT provenance_json FROM runs", "-f", "json"],
        &env,
    );
    assert!(
        text(&o).contains("off (OXID_AGENT_DETECT=0)"),
        "{}",
        text(&o)
    );
}

/// #104: a provider `dev_overrides` entry of the CLI configuration is refused in agent mode.
#[test]
fn agent_mode_refuses_dev_overrides() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("main.tf"),
        "terraform {\n  required_providers {\n    null = { source = \"hashicorp/null\" }\n  }\n}\nresource \"null_resource\" \"a\" {}\n",
    )
    .unwrap();
    let rc = dir.path().join("cli.tfrc");
    std::fs::write(
        &rc,
        format!(
            "provider_installation {{\n  dev_overrides {{\n    \"hashicorp/null\" = \"{}\"\n  }}\n  direct {{}}\n}}\n",
            // Forward slashes: a Windows path's backslashes are escapes in an HCL string.
            dir.path().display().to_string().replace('\\', "/")
        ),
    )
    .unwrap();
    let env = [
        ("OXID_AGENT_ID", "bot-1".to_string()),
        ("TF_CLI_CONFIG_FILE", rc.display().to_string()),
    ];
    let o = oxid(dir.path(), &["init"], &env);
    assert!(!o.status.success(), "{}", text(&o));
    assert!(text(&o).contains("dev_overrides entry"), "{}", text(&o));
    assert!(text(&o).contains("is for a human to run"), "{}", text(&o));
}

/// The state environments to run a CLI test in: SQLite, then a PostgreSQL schema of its own
/// when `OXID_TEST_PG_URL` is set (dropped by the returned guard).
type Env = Vec<(&'static str, String)>;

fn backends(name: &str) -> Vec<(Env, Option<PgSchema>)> {
    let mut out = vec![(Vec::new(), None)];
    if let Some(url) = common::pg_url() {
        let schema = format!("h112_h_sec2_{name}_{}", std::process::id());
        out.push((
            vec![
                ("OXID_DATABASE_URL", url.clone()),
                ("OXID_DATABASE_SCHEMA", schema.clone()),
            ],
            Some(PgSchema { url, schema }),
        ));
    }
    out
}

struct PgSchema {
    url: String,
    schema: String,
}

impl PgSchema {
    /// Whether any text column of any table in the schema holds `needle`.
    fn holds(&self, needle: &str) -> bool {
        self.sql(&format!(
            "SELECT count(*)::text FROM (SELECT to_jsonb(t)::text AS j FROM {s}.resources t \
             UNION ALL SELECT to_jsonb(t)::text FROM {s}.resource_history t \
             UNION ALL SELECT to_jsonb(t)::text FROM {s}.runs t) x WHERE j LIKE '%{needle}%'",
            s = self.schema
        )) != "0"
    }

    fn sql(&self, q: &str) -> String {
        let (url, q) = (self.url.clone(), q.to_string());
        std::thread::spawn(move || {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                use sqlx::Connection;
                let mut c = sqlx::PgConnection::connect(&url).await.unwrap();
                sqlx::query_scalar::<_, String>(&q)
                    .fetch_one(&mut c)
                    .await
                    .unwrap()
            })
        })
        .join()
        .unwrap()
    }
}

impl Drop for PgSchema {
    fn drop(&mut self) {
        let (url, schema) = (self.url.clone(), self.schema.clone());
        let _ = std::thread::spawn(move || {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                use sqlx::Connection;
                if let Ok(mut c) = sqlx::PgConnection::connect(&url).await {
                    let sql = format!("DROP SCHEMA IF EXISTS {schema} CASCADE");
                    let _ = sqlx::raw_sql(&sql).execute(&mut c).await;
                }
            })
        })
        .join();
    }
}

/// #87: an import block whose `id` is an ephemeral value is refused, and `import resource` of
/// an object that holds an ephemeral input is refused: neither secret reaches the database,
/// its history or runs, on SQLite and PostgreSQL.
#[cfg(feature = "postgres")]
#[test]
fn imports_never_store_ephemeral_values() {
    const CANARY: &str = "canary-ephemeral-5f1d2c";
    for (env, pg) in backends("imp") {
        let dir = tempfile::tempdir().unwrap();
        let tf = "variable \"e\" {\n  type      = string\n  ephemeral = true\n}\n\
                  resource \"terraform_data\" \"a\" {}\n";
        std::fs::write(dir.path().join("main.tf"), tf).unwrap();
        let mut env = env.clone();
        env.push(("TF_VAR_e", CANARY.to_string()));
        assert!(oxid(dir.path(), &["init"], &env).status.success());
        let o = oxid(dir.path(), &["import", "terraform_data.a", CANARY], &env);
        assert!(!o.status.success(), "{}", text(&o));
        assert!(text(&o).contains("import refused"), "{}", text(&o));
        std::fs::write(
            dir.path().join("main.tf"),
            format!("{tf}import {{\n  to = terraform_data.a\n  id = var.e\n}}\n"),
        )
        .unwrap();
        let o = oxid(dir.path(), &["apply", "-auto-approve"], &env);
        assert!(!o.status.success(), "{}", text(&o));
        assert!(text(&o).contains("cannot be ephemeral"), "{}", text(&o));
        match &pg {
            Some(pg) => assert!(!pg.holds(CANARY)),
            None => {
                for f in std::fs::read_dir(dir.path().join(".oxid"))
                    .unwrap()
                    .flatten()
                {
                    let bytes = std::fs::read(f.path()).unwrap_or_default();
                    let held = bytes.windows(CANARY.len()).any(|w| w == CANARY.as_bytes());
                    assert!(!held, "{:?}", f.path());
                }
            }
        }
        for f in std::fs::read_dir(dir.path()).unwrap().flatten() {
            let bytes = std::fs::read(f.path()).unwrap_or_default();
            assert!(
                f.file_name() == "main.tf"
                    || !bytes.windows(CANARY.len()).any(|w| w == CANARY.as_bytes()),
                "{:?}",
                f.path()
            );
        }
    }
}

/// Review M4: a connect error of the `pg` state reader to a remote server it verifies says how
/// to trust a private CA (Amazon RDS, Cloud SQL) or go back to unchecked TLS.
#[cfg(feature = "postgres")]
#[test]
fn pg_reader_connect_errors_name_the_tls_way_out() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("main.tf"),
        "terraform {\n  backend \"pg\" {\n    conn_str = \"postgres://u:p@db.invalid/x\"\n  }\n}\n",
    )
    .unwrap();
    let o = oxid(dir.path(), &["init"], &[]);
    assert!(!o.status.success(), "{}", text(&o));
    for hint in ["sslrootcert=<CA bundle file>", "sslmode=require"] {
        assert!(text(&o).contains(hint), "{}", text(&o));
    }
}

/// Review LOW (a): a bare number of OXID_QUERY_TIMEOUT is seconds (it was milliseconds), so a
/// quick query under `1` still runs; `1ms` stops a long one.
#[test]
fn query_timeout_bare_number_is_seconds() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), "").unwrap();
    assert!(oxid(dir.path(), &["init"], &[]).status.success());
    let slow = "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 200000) \
                SELECT count(*) AS c FROM r";
    let o = oxid(
        dir.path(),
        &["query", slow],
        &[("OXID_QUERY_TIMEOUT", "5".into())],
    );
    assert!(o.status.success(), "{}", text(&o));
    let o = oxid(
        dir.path(),
        &["query", slow],
        &[("OXID_QUERY_TIMEOUT", "1ms".into())],
    );
    assert!(text(&o).contains("ran longer than"), "{}", text(&o));
}

/// Security QA: every refusal of agent mode's policy table is `approval_required` with
/// `next: ask_human` in `--json` (the provider ones were `internal`, the refusal only in
/// `details`): a `dev_overrides` entry, OXID_INSECURE_SKIP_PROVIDER_SIGNATURE=1 (in `init` and
/// `plan`), and a provider the lock file does not name from `-plugin-dir`.
#[test]
fn agent_mode_provider_refusals_are_approval_required_in_json() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(
        d.join("main.tf"),
        "terraform {\n  required_providers {\n    null = { source = \"hashicorp/null\", version = \"3.2.4\" }\n  }\n}\nresource \"null_resource\" \"a\" {}\n",
    )
    .unwrap();
    let (os, arch) = oxid::provider::registry::detect_platform();
    let pkg = d.join(format!(
        "pd/registry.terraform.io/hashicorp/null/3.2.4/{os}_{arch}"
    ));
    std::fs::create_dir_all(&pkg).unwrap();
    std::fs::write(pkg.join("terraform-provider-null_v3.2.4_x5"), "#!/bin/sh\n").unwrap();
    let rc = d.join("cli.tfrc");
    std::fs::write(
        &rc,
        format!(
            "provider_installation {{\n  dev_overrides {{\n    \"hashicorp/null\" = \"{}\"\n  }}\n  direct {{}}\n}}\n",
            // Forward slashes: a Windows path's backslashes are escapes in an HCL string.
            d.display().to_string().replace('\\', "/")
        ),
    )
    .unwrap();
    let agent = ("OXID_AGENT_ID", "bot-1".to_string());
    let skip = ("OXID_INSECURE_SKIP_PROVIDER_SIGNATURE", "1".to_string());
    let dev = ("TF_CLI_CONFIG_FILE", rc.display().to_string());
    let cases: [(&[&str], Env, &str); 5] = [
        (
            &["init", "--json"],
            vec![agent.clone(), dev.clone()],
            "dev_overrides entry",
        ),
        (
            &["plan", "--json"],
            vec![agent.clone(), dev],
            "dev_overrides entry",
        ),
        (
            &["init", "--json"],
            vec![agent.clone(), skip.clone()],
            "SIGNATURE=1 is for a human",
        ),
        (
            &["plan", "--json"],
            vec![agent.clone(), skip],
            "SIGNATURE=1 is for a human",
        ),
        (
            &["init", "-plugin-dir=pd", "--json"],
            vec![agent],
            "the lock file does not name",
        ),
    ];
    for (args, env, says) in cases {
        let o = oxid(d, args, &env);
        assert!(!o.status.success(), "{args:?}");
        let doc: serde_json::Value =
            serde_json::from_slice(&o.stdout).unwrap_or_else(|_| panic!("{args:?}: {}", text(&o)));
        assert_eq!(doc["error"]["code"], "approval_required", "{args:?}: {doc}");
        assert_eq!(doc["error"]["next"], "ask_human", "{args:?}: {doc}");
        let message = doc["error"]["message"].as_str().unwrap();
        assert!(message.contains(says), "{args:?}: {message}");
        assert!(
            message.contains("is for a human to run"),
            "{args:?}: {message}"
        );
    }
}

/// Security QA LOW (a): `file()` of a FIFO fails at once instead of waiting in open() for a
/// writer.
#[cfg(unix)]
#[test]
fn file_of_a_fifo_fails_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let fifo = dir.path().join("f");
    assert!(Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .unwrap()
        .success());
    std::fs::write(
        dir.path().join("main.tf"),
        "output \"x\" {\n  value = file(\"f\")\n}\n",
    )
    .unwrap();
    assert!(oxid(dir.path(), &["init"], &[]).status.success());
    let mut child = Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir.path())
        .args(["-c", ".", "-w", ".oxid", "plan"])
        .env("OXID_AGENT_DETECT", "0")
        .env_remove("OXID_AGENT_ID")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let started = std::time::Instant::now();
    while child.try_wait().unwrap().is_none() {
        if started.elapsed() > std::time::Duration::from_secs(30) {
            let _ = child.kill();
            panic!("file() of a FIFO hung");
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let o = child.wait_with_output().unwrap();
    assert!(!o.status.success());
    assert!(text(&o).contains("not a regular file"), "{}", text(&o));
}
