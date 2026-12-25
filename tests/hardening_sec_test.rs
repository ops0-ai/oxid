//! 0.11.2 security hardening: secrets kept out of parse errors and child environments, bounded
//! decoders and evaluation, and log files that cannot be redirected. CLI tests run `oxid` in a
//! temporary directory on SQLite and, with `OXID_TEST_PG_URL`, in their own PostgreSQL schema.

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

/// The state environments to run a CLI test in: SQLite, then a PostgreSQL schema of its own
/// when `OXID_TEST_PG_URL` is set (dropped by the returned guard).
type Env = Vec<(&'static str, String)>;

fn backends(name: &str) -> Vec<(Env, Option<PgSchema>)> {
    let mut out = vec![(Vec::new(), None)];
    if let Some(url) = common::pg_url() {
        let schema = format!("h112_c_sec_{name}_{}", std::process::id());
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

impl Drop for PgSchema {
    fn drop(&mut self) {
        #[cfg(feature = "postgres")]
        {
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
}

const SECRET: &str = "S3cretValue123";

/// #53: a state file whose field has the wrong type is refused by line and column; serde's
/// text, which quotes the value, reaches neither the terminal, `--json` nor `runs`.
#[test]
fn tfstate_parse_errors_do_not_quote_values() {
    for (env, _guard) in backends("tfstate") {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        std::fs::write(d.join("main.tf"), "").unwrap();
        let state = format!(
            r#"{{"version":4,"serial":"{SECRET}","lineage":"l","outputs":{{}},"resources":[]}}"#
        );
        std::fs::write(d.join("t.tfstate"), state).unwrap();
        for json in [false, true] {
            let mut args = vec!["import", "tfstate", "t.tfstate"];
            if json {
                args.push("-json");
            }
            let o = oxid(d, &args, &env);
            let t = text(&o);
            assert!(!o.status.success(), "{t}");
            assert!(!t.contains(SECRET), "secret shown:\n{t}");
            assert!(t.contains("line 1 column"), "{t}");
        }
        let o = oxid(d, &["query", "SELECT * FROM runs", "-f", "json"], &env);
        assert!(!text(&o).contains(SECRET), "{}", text(&o));
    }
}

/// #53: the same for an errored-objects file given to `oxid state recover`.
#[test]
fn errored_file_parse_errors_do_not_quote_values() {
    for (env, _guard) in backends("recover") {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        std::fs::write(d.join("main.tf"), "").unwrap();
        std::fs::write(
            d.join("errored.json"),
            format!(r#"{{"format_version":"{SECRET}"}}"#),
        )
        .unwrap();
        assert!(oxid(d, &["init"], &env).status.success());
        let o = oxid(d, &["state", "recover", "errored.json"], &env);
        let t = text(&o);
        assert!(!o.status.success(), "{t}");
        assert!(!t.contains(SECRET), "secret shown:\n{t}");
        assert!(t.contains("line 1 column"), "{t}");
    }
}

/// #170: the Debug form of an encryption configuration names the arguments, not their values.
#[test]
fn encryption_config_debug_hides_the_passphrase() {
    let cfg = oxid::state::tofu_encryption::parse(&format!(
        r#"key_provider "pbkdf2" "k" {{
  passphrase = "{SECRET}-long-enough-passphrase"
}}
method "aes_gcm" "m" {{
  keys = key_provider.pbkdf2.k
}}
state {{
  method = method.aes_gcm.m
}}"#
    ))
    .unwrap();
    let shown = format!("{cfg:?}");
    assert!(!shown.contains(SECRET), "{shown}");
    assert!(shown.contains("passphrase"), "{shown}");
}

/// #114: a keyword-form connection string's password reaches neither the banner nor the error.
#[test]
fn keyword_connection_string_password_is_not_shown() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), "").unwrap();
    let url = format!("host=127.0.0.1 port=1 password={SECRET}");
    let o = oxid(dir.path(), &["plan"], &[("OXID_DATABASE_URL", url)]);
    let t = text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(!t.contains(SECRET), "password shown:\n{t}");
}

fn yamldecode(src: &str) -> anyhow::Result<oxid::cty::Value> {
    use oxid::cty::Value as V;
    use oxid::executor::functions::{call, FnEnv};
    call("yamldecode", &[V::string(src)], &FnEnv::default())
}

/// #106: nested aliases ("billion laughs") are refused quickly; ordinary aliases still decode.
#[test]
fn yamldecode_bounds_alias_expansion() {
    let mut doc = String::from("a0: &a0 [x, x, x, x, x, x, x, x, x, x]\n");
    for i in 1..=9 {
        let p = i - 1;
        doc.push_str(&format!(
            "a{i}: &a{i} [*a{p}, *a{p}, *a{p}, *a{p}, *a{p}, *a{p}, *a{p}, *a{p}, *a{p}, *a{p}]\n"
        ));
    }
    let start = std::time::Instant::now();
    let e = yamldecode(&doc).unwrap_err();
    assert!(format!("{e:#}").contains("1000000 values"), "{e:#}");
    assert!(start.elapsed() < std::time::Duration::from_secs(20));
    let v = yamldecode("base: &b {k: v}\nx: *b\ny: [*b, *b]\n").unwrap();
    let expanded = yamldecode("base: {k: v}\nx: {k: v}\ny: [{k: v}, {k: v}]\n").unwrap();
    assert_eq!(v, expanded);
}

/// `parse` fails within a second (a debug build), with the text of its error.
#[track_caller]
fn fails_fast<T>(parse: impl FnOnce() -> anyhow::Result<T>) -> String {
    let start = std::time::Instant::now();
    let e = parse().err().expect("the text parsed");
    assert!(
        // Before the fix these took minutes; a slow CI runner needs a few seconds.
        start.elapsed() < std::time::Duration::from_secs(15),
        "{:?}",
        start.elapsed()
    );
    format!("{e:#}")
}

/// Operators whose operand fails to parse, nested: each level used to double the parse time,
/// as hcl-edit parsed the failed operand again (a fuzzed `encryption` block of 363 bytes took
/// minutes). oxid builds hcl-edit with that fixed (vendor/hcl-edit): they fail at once, on
/// every path that parses HCL. Nesting that parses still does.
#[test]
fn nested_operand_failures_fail_fast() {
    let path = Path::new("main.tf");
    let hcl = |src: String| fails_fast(move || oxid::hcl::parser::parse_hcl(&src, path));
    let fuzzed = |bytes: &[u8]| std::str::from_utf8(&bytes[1..]).unwrap().to_string();
    // The two CI fuzz inputs: an `encryption` block and a lock file.
    let encryption = fuzzed(include_bytes!(
        "../fuzz/corpus/small_configs/5782b46a7ac5ad23"
    ));
    fails_fast(|| oxid::state::tofu_encryption::parse(&encryption));
    assert!(hcl(encryption).contains("HCL parse error"));
    let lock = fuzzed(include_bytes!(
        "../fuzz/corpus/small_configs/b2b1274f394f70d4"
    ));
    assert!(
        fails_fast(|| oxid::provider::lockfile::LockFile::parse(&lock))
            .contains("Failed to parse lock file HCL")
    );
    let deep = "c % c % {".repeat(40);
    assert!(hcl(format!("a = {deep}")).contains("HCL parse error"));
    // 16 levels, then 100 KB.
    hcl(format!(
        "a = {}{}",
        "c % c % {".repeat(16),
        "k = 1\n".repeat(17_000)
    ));
    // In a template, a heredoc, a string holding a line end, a directive's body, a heredoc
    // with a Unicode marker, and a `for` expression (where a line end is no separator).
    let template = format!("x ${{{deep}");
    fails_fast(|| oxid::hcl::parser::parse_template(&template));
    hcl(format!("a = <<EOT\n${{{deep}\nEOT\n"));
    hcl(format!("a = \"\n#${{{deep}"));
    hcl(format!("x = \"%{{if a}}\"#${{{}", "a+a+(".repeat(40)));
    hcl(format!("a = <<\u{c9}OT\n#${{{deep}\n\u{c9}OT\n"));
    hcl(format!("x = {}", "{for k in a : k => a+a+\n".repeat(40)));
    // The CLI configuration and a quoted variable type.
    fails_fast(|| oxid::svchost::parse_cli_config_hcl(&format!("a = {deep}")));
    let ty = format!("object({{a = {deep}");
    fails_fast(|| oxid::cty::typeexpr::parse(&ty, &|_| unreachable!()));

    let objects = format!(
        "locals {{\n  a = {}1{}\n}}\n",
        "{ b = ".repeat(40),
        " }".repeat(40)
    );
    oxid::hcl::parser::parse_hcl(&objects, path).unwrap();
    let operands = format!(
        "locals {{\n  a = {}1{}\n  s = \"${{1 + (2)}} %{{ if true }}x%{{ endif }}\"\n}}\n",
        "1 + (".repeat(16),
        ")".repeat(16)
    );
    oxid::hcl::parser::parse_hcl(&operands, path).unwrap();
    let heredoc = "locals {\n  a = <<\u{c9}OT\n${1 + (2)}\n  \u{c9}OT\n  b = 1\n}\n";
    oxid::hcl::parser::parse_hcl(heredoc, path).unwrap();
}

/// A key repeated in an object is respelled and the text parsed again, a bounded number of
/// times: 50,000 repeats in 1.2 MB took minutes.
#[test]
fn repeated_keys_are_bounded() {
    let path = Path::new("main.tf");
    // 25,000 keys, each given twice (1.2 MB).
    let repeats: String = (0..25_000)
        .map(|i| format!("    key_{i:05} = 1\n    key_{i:05} = 2\n"))
        .collect();
    let src = format!("locals {{\n  a = {{\n{repeats}  }}\n}}\n");
    let e = fails_fast(|| oxid::hcl::parser::parse_hcl(&src, path));
    assert!(e.contains("more than 256 repeated object keys"), "{e}");
    // A few still parse, the last value winning.
    let src = "locals {\n  a = { k = 1, k = 2, k = 3 }\n}\n";
    oxid::hcl::parser::parse_hcl(src, path).unwrap();
}

/// A `-backend-config` file nesting failed operands fails at once.
#[test]
fn backend_config_files_fail_fast() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), "").unwrap();
    let deep = format!("path = {}", "c % c % {".repeat(40));
    std::fs::write(dir.path().join("bc.hcl"), deep).unwrap();
    let start = std::time::Instant::now();
    let o = oxid(dir.path(), &["init", "-backend-config=bc.hcl"], &[]);
    let t = text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(t.contains("is not HCL arguments"), "{t}");
    assert!(start.elapsed() < std::time::Duration::from_secs(30), "{t}");
}

/// `n` locals, each reading the one before, and a resource and an output reading the last.
fn chained_locals(n: usize) -> String {
    let mut tf = String::from("locals {\n  l0 = \"x\"\n");
    for i in 1..n {
        tf.push_str(&format!("  l{i} = \"${{local.l{}}}\"\n", i - 1));
    }
    let last = n - 1;
    tf.push_str(&format!(
        "}}\nresource \"terraform_data\" \"t\" {{\n  input = local.l{last}\n}}\noutput \"o\" {{\n  value = local.l{last}\n}}\n"
    ));
    tf
}

/// #107: a long chain of locals plans; a longer one than oxid evaluates is an error, not a
/// stack overflow that aborts the process.
#[test]
fn deep_local_chains_plan_or_error_without_aborting() {
    for (n, plans) in [(1000, true), (5000, false)] {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("main.tf"), chained_locals(n)).unwrap();
        assert!(oxid(dir.path(), &["init"], &[]).status.success());
        let o = oxid(dir.path(), &["plan"], &[]);
        let t = text(&o);
        assert_eq!(o.status.success(), plans, "{n} locals:\n{t}");
        assert!(!t.contains("overflowed its stack"), "{t}");
        if !plans {
            assert_eq!(o.status.code(), Some(1), "{t}");
            assert!(t.contains("is not supported"), "{t}");
            // The references it went through, shortened: not one line each (security QA).
            assert!(t.lines().count() < 60, "{} lines:\n{t}", t.lines().count());
            assert!(t.contains("more references and locals"), "{t}");
        }
    }
}

/// #171: a `--log-file` or `TF_LOG_PATH` that is a symbolic link to a file is refused and
/// nothing is written through it; the user's own file others may read is made 0600 and used;
/// devices (`/dev/null`, `/dev/stderr`, itself a link on Linux) are used as they are.
#[cfg(unix)]
#[test]
fn log_files_are_private_and_never_followed() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(d.join("main.tf"), "").unwrap();
    let mode = |p: &str| std::fs::metadata(d.join(p)).unwrap().permissions().mode() & 0o777;
    let target = d.join("target.log");
    std::fs::write(&target, "").unwrap();
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o644)).unwrap();
    std::os::unix::fs::symlink(&target, d.join("link.log")).unwrap();
    let o = oxid(d, &["--log-file", "link.log", "validate"], &[]);
    let t = text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(t.contains("is a symbolic link"), "{t}");
    let env = [
        ("TF_LOG", "DEBUG".to_string()),
        ("TF_LOG_PATH", "link.log".to_string()),
    ];
    let o = oxid(d, &["validate"], &env);
    assert!(text(&o).contains("cannot be opened"), "{}", text(&o));
    assert_eq!(std::fs::read(&target).unwrap().len(), 0);
    assert_eq!(mode("target.log"), 0o644);

    // The user's own file others may read: tightened, then written.
    let o = oxid(d, &["--log-file", "target.log", "validate"], &[]);
    let t = text(&o);
    assert!(o.status.success(), "{t}");
    assert!(
        t.contains("target.log was readable by other users (mode 644); it is now 0600"),
        "{t}"
    );
    assert_eq!(mode("target.log"), 0o600);
    assert!(!std::fs::read(&target).unwrap().is_empty());

    for device in ["/dev/null", "/dev/stderr"] {
        let o = oxid(d, &["--log-file", device, "validate"], &[]);
        assert!(o.status.success(), "{device}: {}", text(&o));
        let env = [
            ("TF_LOG", "DEBUG".to_string()),
            ("TF_LOG_PATH", device.to_string()),
        ];
        let o = oxid(d, &["validate"], &env);
        assert!(
            !text(&o).contains("cannot be opened"),
            "{device}: {}",
            text(&o)
        );
    }
    let o = oxid(d, &["--log-file", "own.log", "validate"], &[]);
    assert!(o.status.success(), "{}", text(&o));
    assert_eq!(mode("own.log"), 0o600);
}

const NULL_PROVIDER: &str = r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "3.2.4" }
  }
}
"#;

/// A project whose hashicorp/null 3.2.4 is `script` (a shell script ending in `exec` of the
/// real provider, `$REAL`), installed from a `-plugin-dir`, with `config` after the
/// `required_providers` block.
#[cfg(unix)]
fn wrapped_null(script: &str, config: &str) -> project::Project {
    use std::os::unix::fs::PermissionsExt;
    // One at a time: another test's `init` may be writing the shared cache's copy.
    static SHARED_CACHE: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _one = SHARED_CACHE.lock().unwrap_or_else(|p| p.into_inner());
    let real = project::Project::new(&project::Db::Sqlite, NULL_PROVIDER);
    real.ok(&["init"]);
    // Looked up again before each try below: another test process may replace the shared cache.
    let binary = || {
        walk(&project::plugin_cache().join("registry.terraform.io/hashicorp/null/3.2.4"))
            .into_iter()
            .find(|p| {
                p.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("terraform-provider-null")
            })
            .expect("the null provider binary")
    };
    let mut p = project::Project::new(&project::Db::Sqlite, &format!("{NULL_PROVIDER}{config}"));
    // Its own cache: the shared one holds the real package under the same name.
    let cache = p.join("cache").display().to_string();
    p.set_env("TF_PLUGIN_CACHE_DIR", &cache);
    let os_arch = format!(
        "{}_{}",
        match std::env::consts::OS {
            "macos" => "darwin",
            os => os,
        },
        match std::env::consts::ARCH {
            "aarch64" => "arm64",
            "x86_64" => "amd64",
            a => a,
        }
    );
    let dir = p.join(&format!(
        "pd/registry.terraform.io/hashicorp/null/3.2.4/{os_arch}"
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let wrapper = dir.join("terraform-provider-null_v3.2.4_x5");
    // A hard link: the shared cache's directory may be replaced while this one runs. Not a
    // copy: macOS checks a new executable file at its first start and, on a busy host, may kill
    // it there (the kernel logs "ASP: Security policy would not allow process").
    let copy = p.join("real-provider");
    // A copy only when the link fails (another test replacing the shared cache's directory).
    let linked = (0..5).any(|attempt| {
        if attempt > 0 {
            std::thread::sleep(std::time::Duration::from_secs(1));
            real.ok(&["init"]);
        }
        let binary = binary();
        std::fs::hard_link(&binary, &copy)
            .or_else(|_| std::fs::copy(&binary, &copy).map(drop))
            .is_ok()
    });
    assert!(linked, "the shared cache's null provider kept moving");
    let text = format!("#!/bin/sh\nREAL='{}'\n{script}\n", copy.display());
    std::fs::write(&wrapper, text).unwrap();
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
    p.ok(&["init", "-plugin-dir", "pd"]);
    p
}

#[cfg_attr(not(unix), allow(dead_code))] // only Unix tests use it
fn walk(dir: &Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        match e.file_type().unwrap().is_dir() {
            true => out.extend(walk(&e.path())),
            false => out.push(e.path()),
        }
    }
    out
}

/// #164: a provider that writes bytes that are not UTF-8 to stderr, then more than a pipe
/// holds, and writes to stdout after the handshake, keeps serving (before, the stderr drain
/// stopped at the bad line, so the provider blocked on its next log write).
#[cfg(unix)]
#[test]
fn providers_survive_bad_stderr_and_late_stdout() {
    let script = r#"( printf '\377\376 not text\n' >&2
  head -c 200000 /dev/zero | tr '\0' 'x' >&2; echo >&2
  sleep 1; echo "late stdout line" ) &
exec "$REAL" "$@""#;
    let p = wrapped_null(script, "resource \"null_resource\" \"a\" {}\n");
    let o = p.run(&["apply", "-auto-approve"], &[("TF_LOG_PROVIDER", "TRACE")]);
    let t = project::text(&o);
    assert!(o.status.success(), "{t}");
    assert!(t.contains("1 added"), "{t}");
}

/// A provider that exits before its handshake fails the run at once, even when a process it
/// started still holds its stdout open (before, oxid waited for the 60 s handshake timeout).
#[cfg(unix)]
#[test]
fn a_provider_exiting_before_its_handshake_fails_at_once() {
    let p = wrapped_null(
        "( sleep 20 ) &\necho $! > bg.pid\nexit 3",
        "resource \"null_resource\" \"a\" {}\n",
    );
    let started = std::time::Instant::now();
    let o = p.run(&["plan"], &[]);
    let t = project::text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(
        t.contains("Provider exited before handshake (exit status: 3)"),
        "{t}"
    );
    // What it started is killed with it.
    let pid = std::fs::read_to_string(p.join("bg.pid")).unwrap();
    let alive = || {
        Command::new("kill")
            .args(["-0", pid.trim()])
            .stderr(Stdio::null())
            .status()
            .unwrap()
            .success()
    };
    while alive() && started.elapsed() < std::time::Duration::from_secs(10) {
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert!(!alive(), "the provider's background process still runs");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(15),
        "{t}"
    );
}

/// #97: what a provider logs at DEBUG (a request body holding a sensitive variable's value)
/// reaches `TF_LOG_PATH`, `--log-file` and the terminal masked.
#[cfg(unix)]
#[test]
fn provider_debug_output_is_masked_in_every_log() {
    // Logged every 0.2 s while the provider runs: once at a fixed delay can miss a busy host's run.
    let script = r#"( while sleep 0.2; do printf '{"@level":"debug","@message":"request body password=%s"}\n' "$LEAK" >&2; done ) &
exec "$REAL" "$@""#;
    let config = r#"
variable "pw" {
  type      = string
  sensitive = true
}
resource "null_resource" "a" {
  triggers = { pw = var.pw }
  provisioner "local-exec" {
    command = "sleep 2"
  }
}
"#;
    let p = wrapped_null(script, config);
    let env = [
        ("LEAK", SECRET),
        ("TF_VAR_pw", SECRET),
        ("TF_LOG", "DEBUG"),
        ("TF_LOG_PROVIDER", "DEBUG"),
        ("TF_LOG_PATH", "tf.log"),
    ];
    let o = p.run(&["--log-file", "oxid.log", "apply", "-auto-approve"], &env);
    let t = project::text(&o);
    assert!(o.status.success(), "{t}");
    let log = std::fs::read_to_string(p.join("tf.log")).unwrap();
    assert!(
        log.contains("request body password="),
        "the line was not logged:\n{log}"
    );
    for (what, text) in [("TF_LOG_PATH", log), ("console", t)] {
        assert!(!text.contains(SECRET), "{what} shows the secret:\n{text}");
    }
    let file = std::fs::read_to_string(p.join("oxid.log")).unwrap_or_default();
    assert!(
        !file.contains(SECRET),
        "--log-file shows the secret:\n{file}"
    );
}

/// #51: a provider that never answers ReadDataSource fails the plan once the configured bound
/// passes, naming the RPC and the data source (before, the plan waited forever).
#[test]
fn a_hung_data_source_fails_after_the_rpc_deadline() {
    let p = project::Project::new(
        &project::Db::Sqlite,
        &format!(
            "{NULL_PROVIDER}data \"null_data_source\" \"d\" {{\n  inputs = {{ a = \"b\" }}\n}}\n"
        ),
    );
    p.ok(&["init"]);
    let env = [
        ("OXID_TEST_FAULT", "hang-rpc:ReadDataSource"),
        ("OXID_PROVIDER_RPC_TIMEOUT", "3s"),
    ];
    let started = std::time::Instant::now();
    let o = p.run(&["plan"], &env);
    let t = project::text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(
        t.contains("ReadDataSource for null_data_source: the provider did not answer within 3s"),
        "{t}"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(60),
        "{t}"
    );
    let o = p.run(&["plan"], &[("OXID_PROVIDER_RPC_TIMEOUT", "soon")]);
    assert!(project::text(&o).contains("OXID_PROVIDER_RPC_TIMEOUT=\"soon\" is not a duration"));
}

/// #51: an RPC answered after more than 30 s (the 0.11.1 limit of PlanResourceChange) is
/// waited for.
#[test]
fn a_slow_plan_rpc_is_waited_for() {
    let p = project::Project::new(
        &project::Db::Sqlite,
        &format!("{NULL_PROVIDER}resource \"null_resource\" \"a\" {{}}\n"),
    );
    p.ok(&["init"]);
    let o = p.run(
        &["plan"],
        &[("OXID_TEST_FAULT", "slow-rpc:PlanResourceChange")],
    );
    let t = project::text(&o);
    assert!(o.status.success(), "{t}");
    assert!(t.contains("1 to add"), "{t}");
}

/// #164: the stderr drain reads past a line that is not UTF-8 and past lines longer than its
/// cap, so a provider writing more than a pipe holds never blocks.
#[tokio::test]
async fn stderr_drain_never_stops_early() {
    use tokio::io::AsyncWriteExt;
    let (mut writer, reader) = tokio::io::duplex(1024);
    let drain = tokio::spawn(oxid::provider::protocol::drain_stderr(reader));
    let write = async {
        writer.write_all(b"\xff\xfe not text\n").await.unwrap();
        writer.write_all(&vec![b'x'; 1 << 20]).await.unwrap();
        for _ in 0..10_000 {
            writer
                .write_all(b"{\"@level\":\"trace\",\"@message\":\"m\"}\n")
                .await
                .unwrap();
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(30), write)
        .await
        .expect("the drain stopped reading");
    drop(writer);
    drain.await.unwrap();
}

/// Backend and key-provider credentials (#100), each set to a value no other variable holds.
const STRIPPED: [&str; 7] = [
    "PG_CONN_STR",
    "TF_HTTP_PASSWORD",
    "TF_HTTP_USERNAME",
    "ARM_ACCESS_KEY",
    "ARM_SAS_TOKEN",
    "GOOGLE_BACKEND_CREDENTIALS",
    "BAO_TOKEN",
];

/// An `openbao` key provider that encrypts nothing (no `state` target): its BAO_TOKEN is still
/// a key provider's secret.
const OPENBAO_KEY: &str = r#"
terraform {
  encryption {
    key_provider "openbao" "k" {
      address  = "http://127.0.0.1:9"
      key_name = "k"
    }
  }
}
"#;

/// #100: `local-exec` receives none of the backend and key-provider credentials.
#[test]
fn local_exec_gets_no_backend_or_key_credentials() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    // `cmd /C` on Windows: its `set` prints the environment as `env` does.
    let dump = if cfg!(windows) { "set" } else { "env" };
    let tf = format!(
        "{OPENBAO_KEY}resource \"terraform_data\" \"a\" {{\n  provisioner \"local-exec\" {{\n    command = \"{dump} > env.txt\"\n  }}\n}}\n"
    );
    std::fs::write(d.join("main.tf"), tf).unwrap();
    let mut env: Vec<(&str, String)> = STRIPPED
        .iter()
        .map(|k| (*k, format!("marker-{k}")))
        .collect();
    env.push(("OXID_CANARY", "kept".into()));
    assert!(oxid(d, &["init"], &env).status.success());
    let o = oxid(d, &["apply", "-auto-approve"], &env);
    assert!(o.status.success(), "{}", text(&o));
    let seen = std::fs::read_to_string(d.join("env.txt")).unwrap();
    assert!(seen.contains("OXID_CANARY=kept"), "{seen}");
    for k in STRIPPED {
        assert!(
            !seen.contains(&format!("marker-{k}")),
            "{k} reached local-exec:\n{seen}"
        );
    }
}

/// A `terraform_remote_state` of the azurerm backend with no credentials but the Azure CLI.
#[cfg_attr(not(unix), allow(dead_code))] // only Unix tests use it
const AZURERM_STATE: &str = r#"
data "terraform_remote_state" "r" {
  backend = "azurerm"
  config = {
    storage_account_name = "oxidnotanaccount"
    container_name       = "tfstate"
    key                  = "k"
    resource_group_name  = "rg"
    subscription_id      = "00000000-0000-0000-0000-000000000000"
  }
}
"#;

/// Plan `AZURERM_STATE` with `az` on PATH being `script`.
#[cfg(unix)]
fn plan_with_az(script: &str, env: &[(&str, String)]) -> (tempfile::TempDir, Output) {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(d.join("main.tf"), format!("{OPENBAO_KEY}{AZURERM_STATE}")).unwrap();
    let bin = d.join("bin");
    std::fs::create_dir(&bin).unwrap();
    std::fs::write(bin.join("az"), format!("#!/bin/sh\n{script}\n")).unwrap();
    std::fs::set_permissions(bin.join("az"), std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
    let mut env = env.to_vec();
    env.push(("PATH", path));
    assert!(oxid(d, &["init"], &env).status.success());
    let o = oxid(d, &["plan"], &env);
    (dir, o)
}

/// #100: the Azure CLI gets none of oxid's secrets or the backend and key credentials.
#[cfg(unix)]
#[test]
fn azure_cli_gets_no_oxid_secrets() {
    // Not ARM_ACCESS_KEY and ARM_SAS_TOKEN: the azurerm reader itself would use them.
    let mut env: Vec<(&str, String)> = (STRIPPED.iter())
        .filter(|k| !k.starts_with("ARM_"))
        .map(|k| (*k, format!("marker-{k}")))
        .collect();
    for k in ["OXID_STATE_PASSPHRASE", "OXID_QUERY_DATABASE_URL"] {
        env.push((k, format!("marker-{k}-long-enough")));
    }
    env.push(("TF_ENCRYPTION", "# marker-TF_ENCRYPTION".into()));
    let script = "env > \"$(dirname \"$0\")/env.txt\"; echo '{\"accessToken\":\"t\"}'";
    // The plan fails reading the state (no such account), after `az` ran.
    let (dir, o) = plan_with_az(script, &env);
    let seen = std::fs::read_to_string(dir.path().join("bin/env.txt"))
        .unwrap_or_else(|_| panic!("az did not run:\n{}", text(&o)));
    for (k, _) in &env {
        assert!(
            !seen.contains(&format!("marker-{k}")),
            "{k} reached az:\n{seen}"
        );
    }
}

/// #161 and #109: an `az` that hangs, or prints without end, fails the run within the bound
/// with a message naming the Azure CLI.
#[cfg(unix)]
#[test]
fn azure_cli_calls_are_bounded() {
    for (script, why) in [
        ("exec sleep 600", "did not finish within 2 s"),
        ("exec yes", "wrote more than 1024 KiB"),
    ] {
        let env = [("OXID_TEST_FAULT", "short-timeout:az".to_string())];
        let started = std::time::Instant::now();
        let (_dir, o) = plan_with_az(script, &env);
        let t = text(&o);
        assert!(!o.status.success(), "{t}");
        assert!(t.contains("Azure CLI") && t.contains(why), "{t}");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(60),
            "{t}"
        );
    }
}

/// #109: `base64gunzip` of a bomb and `file` of a device fail with a size error, not by
/// exhausting memory or never returning.
#[test]
fn function_reads_are_bounded() {
    use base64::Engine;
    use oxid::cty::Value as V;
    use oxid::executor::functions::{call, FnEnv};
    use std::io::Write;
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
    let zeros = vec![0u8; 1 << 20];
    for _ in 0..1024 {
        gz.write_all(&zeros).unwrap();
    }
    let bomb = base64::engine::general_purpose::STANDARD.encode(gz.finish().unwrap());
    let e = call("base64gunzip", &[V::string(&bomb)], &FnEnv::default()).unwrap_err();
    assert!(format!("{e:#}").contains("larger than 256 MiB"), "{e:#}");
    #[cfg(unix)]
    {
        let e = call("file", &[V::string("/dev/zero")], &FnEnv::default()).unwrap_err();
        assert!(format!("{e:#}").contains("not a regular file"), "{e:#}");
    }
}

/// #109: a state server announcing a body larger than oxid reads is refused at once.
#[test]
fn oversized_remote_state_is_refused_early() {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for mut conn in listener.incoming().flatten() {
            let mut buf = [0u8; 4096];
            let _ = conn.read(&mut buf);
            let head = "HTTP/1.1 200 OK\r\nContent-Length: 4294967296\r\n\r\n{\"version\":4,";
            let _ = conn.write_all(head.as_bytes());
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let tf = format!(
        "terraform {{\n  backend \"http\" {{\n    address = \"http://127.0.0.1:{port}/state\"\n  }}\n}}\n"
    );
    std::fs::write(dir.path().join("main.tf"), tf).unwrap();
    let started = std::time::Instant::now();
    let o = oxid(dir.path(), &["init"], &[]);
    let t = text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(t.contains("larger than 2048 MiB"), "{t}");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(30),
        "{t}"
    );
}

fn zip_of(entries: &[(&str, &[u8])]) -> Vec<u8> {
    use std::io::Write;
    let mut buf = std::io::Cursor::new(Vec::new());
    let mut zip = zip::ZipWriter::new(&mut buf);
    for (name, data) in entries {
        zip.start_file(*name, zip::write::SimpleFileOptions::default())
            .unwrap();
        zip.write_all(data).unwrap();
    }
    zip.finish().unwrap();
    buf.into_inner()
}

/// #99: a provider archive entry that is not one plain file name (a drive, a stream, a device
/// name) or repeats another but for case is refused.
#[test]
fn provider_archive_entry_names_are_plain() {
    use oxid::provider::registry::extract_provider_archive;
    let bin: (&str, &[u8]) = ("terraform-provider-x_v1.0.0_x5", b"bin");
    let ok = zip_of(&[bin, ("LICENSE.txt", b"MPL"), ("CHANGELOG+notes.md", b"")]);
    let dir = tempfile::tempdir().unwrap();
    assert!(extract_provider_archive(&ok, dir.path()).is_ok());
    for evil in [
        "C:main.tf",
        "x:stream",
        "NUL",
        "nul.txt",
        "COM1.log",
        "a b",
        "terraform-provider-X_v1.0.0_x5",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let e = extract_provider_archive(&zip_of(&[bin, (evil, b"x")]), dir.path()).unwrap_err();
        assert!(e.to_string().contains("unsafe entry name"), "{evil}: {e}");
    }
}

/// #99: a mirror archive whose hash the lock file does not hold is refused before anything is
/// unpacked.
#[test]
fn unlocked_mirror_archives_are_never_unpacked() {
    use oxid::provider::cache::Target;
    use oxid::provider::install::{install_mirrored, LockUse};
    let dir = tempfile::tempdir().unwrap();
    let lock = dir.path().join(".terraform.lock.hcl");
    std::fs::write(
        &lock,
        "provider \"registry.terraform.io/hashicorp/null\" {\n  version = \"3.2.4\"\n  hashes = [\"h1:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\"]\n}\n",
    )
    .unwrap();
    let archive = zip_of(&[("terraform-provider-null_v3.2.4_x5", &vec![0u8; 1 << 20])]);
    let cache = dir.path().join("cache/null/3.2.4");
    let target = Target::local(&cache);
    let use_lock = LockUse {
        file: &lock,
        upgrade: false,
        readonly: false,
    };
    let e = install_mirrored(
        &archive,
        &[],
        "registry.terraform.io/hashicorp/null",
        "3.2.4",
        &target,
        &use_lock,
    )
    .unwrap_err();
    assert!(
        format!("{e:#}").contains("doesn't match any of the checksums"),
        "{e:#}"
    );
    // No staging directory was made, so nothing was written.
    assert!(!dir.path().join("cache").exists());
}

/// #111: every spelling of the public registry's host pins HashiCorp's key for `hashicorp/*`,
/// and lock addresses use the plain host.
#[test]
fn registry_host_spellings_pin_the_hashicorp_key() {
    use oxid::provider::registry::{normalize_host, RegistryClient};
    let client = RegistryClient::new();
    for host in [
        "registry.terraform.io",
        "registry.terraform.io.",
        "registry.terraform.io:443",
        "Registry.Terraform.IO.:443",
    ] {
        assert!(
            client.for_host(host).pins_hashicorp_key("hashicorp"),
            "{host}"
        );
        assert_eq!(normalize_host(host), "registry.terraform.io");
    }
    assert!(!client
        .for_host("registry.terraform.io:8443")
        .pins_hashicorp_key("hashicorp"));
    assert_eq!(
        oxid::provider::lockfile::provider_address("registry.terraform.io.", "hashicorp", "null"),
        "registry.terraform.io/hashicorp/null"
    );
}

/// #111: a provider archive offered over plain http is refused before it is downloaded.
#[tokio::test]
async fn plain_http_provider_downloads_are_refused() {
    use oxid::provider::registry::{detect_platform, ProviderSource, RegistryClient};
    let (os, arch) = detect_platform();
    let source = ProviderSource {
        namespace: "acme".into(),
        provider_type: "null".into(),
        version: "1.0.0".into(),
        filename: format!("terraform-provider-null_1.0.0_{os}_{arch}.zip"),
        os,
        arch,
        download_url: "http://example.invalid/p.zip".into(),
        shasum: "0".repeat(64),
        protocols: vec!["5.0".into()],
        shasums_url: "https://example.invalid/SHA256SUMS".into(),
        shasums_signature_url: "https://example.invalid/SHA256SUMS.sig".into(),
        signing_keys: vec![],
    };
    let dir = tempfile::tempdir().unwrap();
    let client = RegistryClient::with_base_url("https://example.invalid")
        .with_lock_file(dir.path().join(".terraform.lock.hcl"));
    let e = client
        .download_provider(&source, &dir.path().join("null"))
        .await
        .unwrap_err();
    assert!(
        format!("{e:#}").contains("only https URLs are allowed"),
        "{e:#}"
    );
}

/// #111: a registry key whose subkey is not flagged for signing does not verify a signature
/// that subkey made.
#[test]
fn signatures_need_a_subkey_flagged_for_signing() {
    use oxid::provider::registry::verify_detached_signature;
    use pgp::composed::{
        ArmorOptions, DetachedSignature, KeyType, SecretKeyParamsBuilder, SignedPublicKey,
        SubkeyParamsBuilder,
    };
    use pgp::crypto::hash::HashAlgorithm;
    use pgp::ser::Serialize;
    use pgp::types::Password;
    let sums = b"aaaa  terraform-provider-x_1.0.0_linux_amd64.zip\n";
    for can_sign in [true, false] {
        let mut sub = SubkeyParamsBuilder::default();
        sub.key_type(KeyType::Ed25519Legacy).can_sign(can_sign);
        let mut params = SecretKeyParamsBuilder::default();
        params
            .key_type(KeyType::Ed25519Legacy)
            .can_certify(true)
            .primary_user_id("Signer <s@example.com>".into())
            .subkey(sub.build().unwrap());
        let secret = params
            .build()
            .unwrap()
            .generate(rand::thread_rng())
            .unwrap();
        let public = SignedPublicKey::from(secret.clone())
            .to_armored_string(ArmorOptions::default())
            .unwrap();
        let sig = DetachedSignature::sign_binary_data(
            rand::thread_rng(),
            &secret.secret_subkeys[0].key,
            &Password::empty(),
            HashAlgorithm::Sha256,
            &sums[..],
        )
        .unwrap()
        .to_bytes()
        .unwrap();
        let got = verify_detached_signature(sums, &sig, &[public]);
        assert_eq!(got.is_ok(), can_sign, "can_sign {can_sign}: {got:?}");
    }
}

/// #161: a KMS endpoint that accepts and never answers fails the run within the client's
/// timeouts (two seconds per attempt here, through the debug fault), not never.
#[test]
fn a_silent_kms_endpoint_fails_in_bounded_time() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for conn in listener.incoming().flatten() {
            held.push(conn);
        }
    });
    let block = "key_provider \"aws_kms\" \"main\" {\n  kms_key_id = \"arn:aws:kms:eu-central-1:111122223333:key/aaaa\"\n  region = \"eu-central-1\"\n}\n\
                 method \"aes_gcm\" \"main\" {\n  keys = key_provider.aws_kms.main\n}\n\
                 state {\n  method = method.aes_gcm.main\n}\n";
    let mut p = project::Project::new(
        &project::Db::Sqlite,
        "resource \"terraform_data\" \"a\" {}\n",
    );
    for (k, v) in [
        ("TF_ENCRYPTION", block),
        ("AWS_ENDPOINT_URL_KMS", &url),
        ("AWS_ACCESS_KEY_ID", "AKIDSTUB"),
        ("AWS_SECRET_ACCESS_KEY", "stub"),
        ("AWS_EC2_METADATA_DISABLED", "true"),
    ] {
        p.set_env(k, v);
    }
    p.ok(&["init"]);
    let started = std::time::Instant::now();
    let o = p.run(
        &["apply", "-auto-approve"],
        &[("OXID_TEST_FAULT", "short-timeout:kms")],
    );
    let t = project::text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(60),
        "{t}"
    );
}
