//! Kill -9 at every commit boundary of the commands that write state outside apply (#49):
//! `import tfstate`, `init` adoption, `sync`, `state mv`, `state rm`, `taint`, `import
//! resource`, `state export`, the key changes and the migrations, on SQLite and PostgreSQL
//! (`OXID_TEST_PG_URL`).
//!
//! Each step is a debug-only `OXID_TEST_FAULT=kill-at:<operation>:<step>` (or the key changes'
//! `kill-encryption-batch:1`). For each one the test kills the command there, then checks that
//! the state opens, that its rows are either as before the command or as after it (none lost or
//! duplicated), that running the command again completes it, that `oxid plan` shows what the
//! command leaves to do, that the killed process's locks are taken back (an apply goes through
//! and leaves no lock), and that the canary secret is nowhere in plain text: the database file,
//! its WAL, the pre-0.11 copy, errored-objects files, or any PostgreSQL table.
//!
//! The run steps (`begun`, `written`, `finished`) are the boundaries every run has: its row
//! started, its write committed, its row finished; its locks are released after the last.
// Unix only: a killed run's locks are reclaimed before their lease ends only by same-host
// reaping, which Windows does not do (they wait out the lease there); see tests/WINDOWS.md.
#![cfg(unix)]

mod common;
#[path = "common/project.rs"]
mod project;

use project::{Db, Project};

const CONFIG: &str = r#"
variable "pw" {
  type      = string
  sensitive = true
}
resource "terraform_data" "a" {
  input = var.pw
}
resource "terraform_data" "b" {
  input = "plain-b"
}
"#;

const PASS: &str = "correct-horse-battery-staple-1";
const NEW_PASS: &str = "correct-horse-battery-staple-2";
const RUN_STEPS: &[&str] = &["begun", "written", "finished"];

/// The lock lease the commands take here (debug `OXID_TEST_LOCK_TTL_SECS`): a dead holder on
/// this host is reaped once its locks missed a renewal, three tenths of it (#122).
const LOCK_TTL: &str = "10";

/// Until the killed command's locks missed a renewal (three tenths of [`LOCK_TTL`]), so the
/// next command reaps them; well before their lease ends.
fn wait_for_reaping() {
    std::thread::sleep(std::time::Duration::from_millis(3500));
}

struct Case {
    /// The killed command.
    args: &'static [&'static str],
    /// The `kill-at` operation and the steps it is killed at (`batch:1`: after the first
    /// re-encryption batch).
    op: &'static str,
    steps: &'static [&'static str],
    /// Prepares the project (`init` included); returns a project the case needs to stay.
    setup: fn(&mut Project) -> Option<Project>,
    /// Whether the command's change is in state.
    done: fn(&Project) -> bool,
    /// `oxid plan -detailed-exitcode` once it is.
    plan: i32,
    /// The command leaves values in plain text by design (`encryption disable`).
    plain: bool,
}

/// A project on `db` whose sensitive variable is a canary, encrypted with [`PASS`].
fn base(db: &Db, canary: &str) -> Project {
    let mut p = Project::new(db, CONFIG);
    p.set_env("TF_VAR_pw", canary);
    p.set_env("OXID_STATE_PASSPHRASE", PASS);
    p.set_env("OXID_TEST_PBKDF2_ROUNDS", "1000");
    p
}

fn applied(p: &mut Project) -> Option<Project> {
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    None
}

/// Another project (SQLite, plain) applied with the same canary, its state exported to
/// `x.tfstate` in its directory.
fn exported(p: &Project) -> Project {
    let mut src = Project::new(&Db::Sqlite, CONFIG);
    src.set_env("TF_VAR_pw", &env_of(p, "TF_VAR_pw"));
    src.ok(&["init"]);
    src.ok(&["apply", "-auto-approve"]);
    src.ok(&["state", "export", "-out=x.tfstate"]);
    src
}

fn env_of(p: &Project, k: &str) -> String {
    p.env.iter().find(|(n, _)| n == k).unwrap().1.clone()
}

fn snapshot(p: &Project) -> Vec<Option<String>> {
    let mut s = p.query("SELECT address || '|' || status FROM resources ORDER BY address");
    s.extend(p.query("SELECT CAST(count(*) AS TEXT) FROM resource_history"));
    s
}

fn has(p: &Project, address: &str) -> bool {
    !p.query(&format!(
        "SELECT 1 FROM resources WHERE address = '{address}'"
    ))
    .is_empty()
}

fn status_json(p: &Project) -> serde_json::Value {
    let o = run_new(p, &["state", "encryption", "status", "-json"]);
    serde_json::from_slice(&o.stdout).unwrap_or_default()
}

/// Encrypted, every row as the mode says, no rekey left to finish, opened by the current key.
fn sealed_and_open(p: &Project) -> bool {
    let st = status_json(p);
    st["enabled"] == true
        && st["unmigrated_rows"] == 0
        && st["rekey_unfinished"] == false
        && st["enable_unfinished"] == false
        && run_new(p, &["plan"]).status.success()
}

fn cases(sqlite: bool) -> Vec<(&'static str, Case)> {
    let mut v = vec![
        (
            "state_rm",
            Case {
                args: &["state", "rm", "terraform_data.b"],
                op: "state rm",
                steps: RUN_STEPS,
                setup: applied,
                done: |p| !has(p, "terraform_data.b"),
                plan: 2,
                plain: false,
            },
        ),
        (
            "state_mv",
            Case {
                args: &["state", "mv", "terraform_data.b", "terraform_data.c"],
                op: "state mv",
                steps: RUN_STEPS,
                setup: applied,
                done: |p| has(p, "terraform_data.c"),
                plan: 2,
                plain: false,
            },
        ),
        (
            "taint",
            Case {
                args: &["taint", "terraform_data.a"],
                op: "taint",
                steps: RUN_STEPS,
                setup: applied,
                done: |p| {
                    p.query("SELECT status FROM resources WHERE address = 'terraform_data.a'")
                        == [Some("tainted".to_string())]
                },
                plan: 2,
                plain: false,
            },
        ),
        (
            "state_export",
            Case {
                args: &["state", "export"],
                op: "state export",
                steps: RUN_STEPS,
                setup: |p| {
                    applied(p);
                    p.set_env("CRASH_SERIAL", &serial(p).to_string());
                    None
                },
                done: |p| serial(p) > env_of(p, "CRASH_SERIAL").parse::<i64>().unwrap(),
                plan: 0,
                plain: false,
            },
        ),
        (
            "import_tfstate",
            Case {
                args: &["import", "tfstate", "CRASH_SRC"],
                op: "import",
                steps: RUN_STEPS,
                setup: |p| {
                    p.ok(&["init"]);
                    let src = exported(p);
                    p.set_env("CRASH_SRC", src.join("x.tfstate").to_str().unwrap());
                    Some(src)
                },
                done: |p| has(p, "terraform_data.a"),
                plan: 0,
                plain: false,
            },
        ),
        (
            "init_adoption",
            Case {
                args: &["init"],
                op: "import",
                steps: RUN_STEPS,
                setup: |p| {
                    let src = exported(p);
                    std::fs::copy(src.join("x.tfstate"), p.join("terraform.tfstate")).unwrap();
                    None
                },
                done: has_rows,
                plan: 0,
                plain: false,
            },
        ),
        (
            "sync",
            Case {
                args: &["sync", "--state-file", "CRASH_SRC"],
                op: "sync",
                steps: RUN_STEPS,
                setup: |p| {
                    p.ok(&["init"]);
                    let src = exported(p);
                    p.ok(&["import", "tfstate", src.join("x.tfstate").to_str().unwrap()]);
                    src.write("main.tf", &CONFIG.replace("plain-b", "plain-b2"));
                    src.ok(&["apply", "-auto-approve"]);
                    src.ok(&["state", "export", "-out=y.tfstate"]);
                    p.set_env("CRASH_SRC", src.join("y.tfstate").to_str().unwrap());
                    Some(src)
                },
                done: |p| {
                    let o = p.run(&["state", "show", "terraform_data.b"], &[]);
                    project::text(&o).contains("plain-b2")
                },
                plan: 2,
                plain: false,
            },
        ),
        (
            "import_resource",
            Case {
                args: &["import", "resource", "terraform_data.c", "c-id"],
                op: "import resource",
                steps: RUN_STEPS,
                setup: |p| {
                    applied(p);
                    p.write(
                        "main.tf",
                        &format!("{CONFIG}resource \"terraform_data\" \"c\" {{}}\n"),
                    );
                    None
                },
                done: |p| has(p, "terraform_data.c"),
                plan: 0,
                plain: false,
            },
        ),
        (
            "encryption_enable",
            Case {
                args: &["state", "encryption", "enable", "-auto-approve"],
                op: "encryption enable",
                steps: &["key-written", "batch:1", "resealed", "unlocked"],
                setup: |p| {
                    p.unset_env("OXID_STATE_PASSPHRASE");
                    applied(p);
                    p.set_env("OXID_STATE_PASSPHRASE", PASS);
                    None
                },
                done: sealed_and_open,
                plan: 0,
                plain: false,
            },
        ),
        (
            "encryption_rotate_key",
            Case {
                args: &["state", "encryption", "rotate-key"],
                op: "encryption rotate-key",
                steps: &["rewrapped"],
                setup: rotating,
                done: |p| run_new(p, &["plan"]).status.success(),
                plan: 0,
                plain: false,
            },
        ),
        (
            "encryption_rekey",
            Case {
                args: &["state", "encryption", "rekey", "-auto-approve"],
                op: "encryption rekey",
                steps: &["key-written", "batch:1", "resealed", "keys-deleted"],
                setup: rotating,
                done: sealed_and_open,
                plan: 0,
                plain: false,
            },
        ),
        (
            "encryption_disable",
            Case {
                args: &["state", "encryption", "disable", "-auto-approve"],
                op: "encryption disable",
                steps: &[
                    "begun",
                    "batch:1",
                    "resealed",
                    "keys-deleted",
                    "written",
                    "finished",
                ],
                setup: applied,
                done: |p| status_json(p)["enabled"] == false,
                plan: 0,
                plain: true,
            },
        ),
        (
            "encryption_disable_lost_key",
            Case {
                args: &[
                    "state",
                    "encryption",
                    "disable",
                    "-lost-key",
                    "-auto-approve",
                ],
                op: "encryption disable -lost-key",
                steps: &[
                    "begun",
                    "key-written",
                    "resealed",
                    "keys-deleted",
                    "written",
                    "finished",
                ],
                setup: |p| {
                    applied(p);
                    // The passphrase is lost: a new one is configured.
                    p.set_env("OXID_STATE_PASSPHRASE", NEW_PASS);
                    None
                },
                done: sealed_and_open,
                // terraform_data.a's input was dropped: set again.
                plan: 2,
                plain: false,
            },
        ),
    ];
    if sqlite {
        v.push((
            "migrate_sqlite",
            Case {
                args: &["state", "migrate"],
                op: "migrate sqlite",
                steps: &["backup-copied", "backup-saved", "before-commit", "committed"],
                setup: |p| {
                    std::fs::create_dir_all(p.join(".oxid")).unwrap();
                    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                        .join("tests/fixtures/upgrade/oxid-0.10.0.db");
                    std::fs::copy(fixture, p.join(".oxid/oxid.db")).unwrap();
                    p.write(
                        "main.tf",
                        "resource \"terraform_data\" \"kept\" {\n  input = \"from-0.10\"\n}\n\noutput \"kept\" {\n  value = terraform_data.kept.output\n}\n",
                    );
                    p.unset_env("OXID_STATE_PASSPHRASE");
                    None
                },
                done: migrated,
                plan: 0,
                plain: true,
            },
        ));
    } else {
        v.push((
            "migrate_postgres",
            Case {
                args: &["state", "migrate"],
                op: "migrate postgres",
                steps: &["before-commit", "committed"],
                setup: |p| {
                    applied(p);
                    p.exec("DELETE FROM schema_migrations WHERE version = 13");
                    None
                },
                done: migrated,
                plan: 0,
                plain: false,
            },
        ));
    }
    v
}

fn has_rows(p: &Project) -> bool {
    has(p, "terraform_data.a") && has(p, "terraform_data.b")
}

fn serial(p: &Project) -> i64 {
    p.query("SELECT CAST(serial AS TEXT) FROM workspaces WHERE name = 'default'")[0]
        .as_deref()
        .unwrap()
        .parse()
        .unwrap()
}

fn migrated(p: &Project) -> bool {
    let v = p.query("SELECT CAST(MAX(version) AS TEXT) FROM schema_migrations");
    v == [Some(oxid::state::migration::LATEST_VERSION.to_string())]
}

/// Applied with [`PASS`]; the key changes to [`NEW_PASS`] (the old one given as such).
fn rotating(p: &mut Project) -> Option<Project> {
    applied(p);
    p.set_env("OXID_STATE_OLD_PASSPHRASE", PASS);
    p.set_env("OXID_STATE_PASSPHRASE", NEW_PASS);
    None
}

/// `args` as a runner that has only the current key (no old one given).
fn run_new(p: &Project, args: &[&str]) -> std::process::Output {
    let mut cmd = p.cmd(args, &[]);
    cmd.env_remove("OXID_STATE_OLD_PASSPHRASE");
    cmd.output().unwrap()
}

/// Where `canary` is stored in plain text: files under the project directory (but the Terraform
/// state a case imports), and the PostgreSQL tables (as text, and hex for `bytea`).
fn plain_copies(p: &Project, canary: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut dirs = vec![p.path().to_path_buf()];
    while let Some(d) = dirs.pop() {
        for e in std::fs::read_dir(&d).unwrap().flatten() {
            let path = e.path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.file_name().is_some_and(|n| n != "terraform.tfstate")
                && std::fs::read(&path)
                    .unwrap_or_default()
                    .windows(canary.len())
                    .any(|w| w == canary.as_bytes())
            {
                found.push(path.display().to_string());
            }
        }
    }
    if p.env.iter().any(|(k, _)| k == "OXID_DATABASE_URL") {
        let hex: String = canary.bytes().map(|b| format!("{b:02x}")).collect();
        let tables = p.query(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema() AND table_type = 'BASE TABLE'",
        );
        for t in tables.into_iter().flatten() {
            let n = p.query(&format!(
                "SELECT CAST(count(*) AS TEXT) FROM \"{t}\" x WHERE x::text LIKE '%{canary}%' OR x::text LIKE '%{hex}%'"
            ));
            if n != [Some("0".to_string())] {
                found.push(format!("table {t}"));
            }
        }
    }
    found
}

/// Steps of product bugs this file found (fixed in 0.11.2), each run by its own test below and
/// skipped by the others. (case, step, SQLite only: PostgreSQL's dead tuples are not visible to
/// the canary scan.)
const KNOWN_BUGS: &[(&str, &str, bool)] = &[
    ("init_adoption", "begun", false),
    ("encryption_enable", "batch:1", true),
    ("encryption_enable", "resealed", true),
    ("encryption_enable", "unlocked", true),
];

fn run_case(pg: bool, name: &str, case: &Case, bugs: bool) {
    let steps = case.steps.iter();
    let bug = |s: &str| {
        KNOWN_BUGS.contains(&(name, s, false)) || (!pg && KNOWN_BUGS.contains(&(name, s, true)))
    };
    for step in steps.filter(|s| bug(s) == bugs) {
        // A schema of its own for each step (dropped when `db` goes, also on a panic).
        let db = match pg {
            true => match Db::pg() {
                Some(db) => db,
                None => return,
            },
            false => Db::Sqlite,
        };
        let canary = format!("canary-{}", uuid::Uuid::new_v4().simple());
        let mut p = base(&db, &canary);
        p.set_env("OXID_TEST_LOCK_TTL_SECS", LOCK_TTL);
        let _keep = (case.setup)(&mut p);
        let args: Vec<String> = case
            .args
            .iter()
            .map(|a| match *a {
                "CRASH_SRC" => env_of(&p, "CRASH_SRC"),
                a => a.to_string(),
            })
            .collect();
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        let before = snapshot_or_empty(&p);
        // Before -lost-key, the configured key does not open the workspace (by design).
        let opened = name != "encryption_disable_lost_key";
        let fault = match step.strip_prefix("batch:") {
            Some(n) => format!("kill-encryption-batch:{n}"),
            None => format!("kill-at:{}:{step}", case.op),
        };
        let at = format!("{name} killed at {step}");
        let o = p.run(&args, &[("OXID_TEST_FAULT", &fault)]);
        let out = project::text(&o);
        assert!(
            !o.status.success() && out.contains("killed "),
            "{at}: the kill point was not reached ({}):\n{out}",
            o.status
        );
        wait_for_reaping();
        // The state opens; its rows are as before the command, or as after it.
        let listed = p.run(&["state", "list"], &[]);
        // A PostgreSQL read refuses a pending migration (design 0010, 4.4): run migrate again.
        let pending = name == "migrate_postgres"
            && !migrated(&p)
            && project::text(&listed).contains("needs migration(s) 13 before");
        assert!(
            listed.status.success() || !opened || pending,
            "{at}: {}",
            project::text(&listed)
        );
        // A readable inspection (design 0010, 18.1 M5.1): nothing of the killed process is in
        // flight any more.
        if listed.status.success() {
            let o = p.run(&["state", "pending", "inspect", "-json"], &[]);
            let doc: serde_json::Value = serde_json::from_slice(&o.stdout)
                .unwrap_or_else(|e| panic!("{at}: inspect: {e}: {}", project::text(&o)));
            let ops = doc["operations"].as_array().cloned().unwrap_or_default();
            let unknown = ops.iter().any(|o| o["state"] == "unknown");
            assert_eq!(
                o.status.code(),
                Some(if unknown { 2 } else { 0 }),
                "{at}: {doc}"
            );
            assert!(ops.iter().all(|o| o["state"] != "in_flight"), "{at}: {doc}");
        }
        let killed = snapshot(&p);
        if !(case.done)(&p) {
            let again = p.run(&args, &[]);
            assert!(
                again.status.success(),
                "{at}: running it again failed:\n{}",
                project::text(&again)
            );
            assert!((case.done)(&p), "{at}: done once run again");
        }
        let after = snapshot(&p);
        assert!(
            killed == before || killed == after,
            "{at}: rows lost or duplicated:\nbefore {before:?}\nkilled {killed:?}\nafter  {after:?}"
        );
        let mut p = p;
        p.unset_env("OXID_STATE_OLD_PASSPHRASE");
        let plan = p.run(&["plan", "-detailed-exitcode"], &[]);
        assert_eq!(
            plan.status.code(),
            Some(case.plan),
            "{at}: {}",
            project::text(&plan)
        );
        // The killed process's locks are taken back.
        // (A sync mirror refuses apply: there the sync again.)
        match name {
            "sync" => p.ok(&args),
            _ => p.ok(&["apply", "-auto-approve"]),
        };
        assert_eq!(
            p.query("SELECT CAST(count(*) AS TEXT) FROM resource_locks"),
            [Some("0".to_string())],
            "{at}"
        );
        if !case.plain {
            let found = plain_copies(&p, &canary);
            assert!(
                found.is_empty(),
                "{at}: the canary in plain text in {found:?}"
            );
        }
    }
}

/// The rows before the command (as an empty database's when it makes the database).
fn snapshot_or_empty(p: &Project) -> Vec<Option<String>> {
    let made = match p.env.iter().any(|(k, _)| k == "OXID_DATABASE_URL") {
        true => p.query("SELECT CAST(to_regclass('resources') AS TEXT)") != [None],
        false => p.join(".oxid/oxid.db").exists(),
    };
    match made {
        true => snapshot(p),
        false => vec![Some("0".to_string())], // no rows, no history
    }
}

fn case(name: &str, pg: bool) {
    case_steps(name, pg, false)
}

fn case_steps(name: &str, pg: bool, bugs: bool) {
    let all = cases(!pg);
    let (_, c) = all.iter().find(|(n, _)| *n == name).unwrap();
    run_case(pg, name, c, bugs);
}

macro_rules! crash_tests {
    ($($name:ident),* $(,)?) => {
        mod sqlite {
            $(#[test] fn $name() { super::case(stringify!($name), false) })*
        }
        mod postgres {
            $(#[test] fn $name() { super::case(stringify!($name), true) })*
        }
    };
}

crash_tests!(
    state_rm,
    state_mv,
    taint,
    state_export,
    import_tfstate,
    init_adoption,
    sync,
    import_resource,
    encryption_enable,
    encryption_rotate_key,
    encryption_rekey,
    encryption_disable,
    encryption_disable_lost_key,
);

#[test]
fn migrate_sqlite() {
    case("migrate_sqlite", false)
}

#[test]
fn migrate_postgres() {
    case("migrate_postgres", true)
}

/// Found by this file, fixed in 0.11.2. `init` killed after its import run started, before the
/// import committed (`kill-at:import:begun`): the next `init` imported nothing ("0 of 2 are" in
/// the workspace, "Nothing was changed"), since the crashed import run counted as an import, and
/// `oxid plan` planned every object of the Terraform state as a create. Now only a run that
/// wrote state counts: the next `init` imports.
#[test]
fn init_killed_before_its_import_commits_sqlite() {
    case_steps("init_adoption", false, true)
}

#[test]
fn init_killed_before_its_import_commits_postgres() {
    case_steps("init_adoption", true, true)
}

/// `init` killed before its import committed, then `plan` and `apply` (not `init` again): both
/// refuse the state as never imported. Before, they planned every object as a create.
fn plan_after_a_killed_import(pg: bool) {
    let db = match pg {
        true => match Db::pg() {
            Some(db) => db,
            None => return,
        },
        false => Db::Sqlite,
    };
    let p = base(&db, &format!("canary-{}", uuid::Uuid::new_v4().simple()));
    let src = exported(&p);
    std::fs::copy(src.join("x.tfstate"), p.join("terraform.tfstate")).unwrap();
    let o = p.run(&["init"], &[("OXID_TEST_FAULT", "kill-at:import:begun")]);
    assert!(!o.status.success() && project::text(&o).contains("killed "));
    for args in [&["plan"][..], &["apply", "-auto-approve"]] {
        let o = p.run(args, &[]);
        let out = project::text(&o);
        assert!(
            !o.status.success() && out.contains("was never imported"),
            "{args:?}:\n{out}"
        );
    }
    assert!(!has(&p, "terraform_data.a"));
}

#[test]
fn plan_after_a_killed_import_refuses_sqlite() {
    plan_after_a_killed_import(false)
}

#[test]
fn plan_after_a_killed_import_refuses_postgres() {
    plan_after_a_killed_import(true)
}

/// Found by this file, fixed in 0.11.2. `encryption enable` killed after its last batch
/// committed, before it compacted the database (`kill-encryption-batch:1` with one batch,
/// `kill-at:encryption enable:resealed`, `:unlocked`): every row was sealed, so `status` said
/// "Every stored value is encrypted" while the plain values stayed in the SQLite file's free
/// pages. Now `status` (`enable_unfinished`) and every command say to run `enable` again, which
/// compacts.
#[test]
fn enable_killed_before_it_compacts_sqlite() {
    case_steps("encryption_enable", false, true)
}

/// Every operation of the table has a test above (a case added without one is never run).
#[test]
fn every_case_has_a_test() {
    let names: Vec<&str> = cases(true)
        .into_iter()
        .chain(cases(false))
        .map(|(n, _)| n)
        .collect();
    let src = include_str!("crash_points_test.rs");
    for n in names {
        assert!(
            src.contains(&format!("    {n},\n")) || src.contains(&format!("fn {n}()")),
            "{n}"
        );
    }
}
