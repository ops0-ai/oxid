//! The cross-root guard (design 0009, 5.2 and 5.3): in a shared database, a root does not
//! write, or plan a delete over, another root's workspace by mistake. Step 1 compares the
//! state source offline; step 2 the root identity (repository and path) the newest writing run
//! recorded. Temporary git repositories with `https`, `git@` and token-bearing remotes, and a
//! `git mv`. SQLite, and PostgreSQL with `OXID_TEST_PG_URL`.

mod common;
#[path = "backend_import/harness.rs"]
mod harness;
#[path = "common/project.rs"]
mod project;
#[path = "common/roots.rs"]
mod roots;

use harness::config;
use roots::*;
use std::path::{Path, PathBuf};

/// A git repository at `base/name` whose `origin` is `origin` (none: no remote), ignoring
/// oxid's state directories.
fn repo(base: &Path, name: &str, origin: Option<&str>) -> PathBuf {
    let dir = base.join(name);
    std::fs::create_dir_all(&dir).unwrap();
    git(&dir, &["init", "-q", "-b", "main"]);
    if let Some(url) = origin {
        git(&dir, &["remote", "add", "origin", url]);
    }
    std::fs::write(dir.join(".gitignore"), ".oxid/\n.terraform*\n*.tfplan\n").unwrap();
    dir
}

fn git(dir: &Path, args: &[&str]) {
    let o = std::process::Command::new("git")
        .current_dir(dir)
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args(["-c", "commit.gpgsign=false"])
        .args(args)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .unwrap();
    assert!(o.status.success(), "git {args:?}: {}", harness::text(&o));
}

fn commit(dir: &Path) {
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-q", "-m", "change", "--allow-empty"]);
}

/// A root at `base/path` (inside a repository made by [`repo`]), git found up to `base`.
fn root(base: &Path, path: &str, tf: &str, pg: bool) -> Root {
    let mut r = Root::new(base, path, tf, pg);
    r.set("GIT_CEILING_DIRECTORIES", base.to_str().unwrap());
    r
}

/// `t` is the cross-root refusal naming the root that wrote last and this one.
#[track_caller]
fn other_root(t: &str, recorded: &str, now: &str) {
    assert!(
        t.contains(&format!(
            "was last written from {recorded}, and this is {now}"
        )) && t.contains("Set OXID_WORKSPACE for this root"),
        "{t}"
    );
}

const REPO: &str = "https://github.com/acme/infra.git";
const ID: &str = "url:github.com/acme/infra";

// ─── Step 1: the state source ───

/// Roots `net` and `app`, each with a backend of its own, one database: every command of `app`
/// on `default` is refused (`state_mismatch`), nothing written.
#[test]
fn another_roots_backend_is_refused_by_its_source() {
    for pg in dbs() {
        let base = tempfile::tempdir().unwrap();
        let (a, b) = (
            Store::new(Some(harness::tfstate(base.path(), &["a"], "default"))),
            Store::new(Some(harness::tfstate(base.path(), &["b"], "default"))),
        );
        let net = Root::new(
            base.path(),
            "net",
            &format!("{}{}", a.backend(), config(&["a"])),
            pg,
        );
        net.ok(&["init"]);
        net.ok(&["apply", "-auto-approve", "-take-over"]);
        let app = Root::new(
            base.path(),
            "app",
            &format!("{}{}", b.backend(), config(&["b"])),
            pg,
        )
        .sharing(&net);
        for args in [
            &["plan"][..],
            &["apply", "-auto-approve"],
            &["refresh"],
            &["destroy", "-auto-approve"],
            &["taint", "terraform_data.a"],
            &["untaint", "terraform_data.a"],
            &["import", "terraform_data.b", "x"],
            &["state", "rm", "terraform_data.a"],
            &["state", "mv", "terraform_data.a", "terraform_data.z"],
            &["state", "replace-provider", "-auto-approve", "a/b", "c/d"],
        ] {
            let t = app.fails(args);
            assert!(
                t.contains("this root's backend names another state"),
                "{args:?}:\n{t}"
            );
        }
        assert_eq!(net.last_write("default"), "apply");
        assert_eq!(net.addresses("default"), ["terraform_data.a"]);
        assert_eq!(b.requests(), 0, "refused offline");
    }
}

/// A CI runner whose environment sets `TF_HTTP_ADDRESS` otherwise, or a rotated `?token=`,
/// compares equal (`config_hash`); a 0.11.2-recorded hash is not compared, and step 2 decides.
#[test]
fn environment_and_url_queries_do_not_count() {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(harness::tfstate(base.path(), &["a"], "default")));
    let dir = repo(base.path(), "repo", Some(REPO));
    let tf = format!(
        "terraform {{\n  backend \"http\" {{}}\n}}\n{}",
        config(&["a"])
    );
    let mut net = root(base.path(), "repo/net", &tf, false);
    let mut app = root(base.path(), "repo/app", &tf, false).sharing(&net);
    app.set("GIT_CEILING_DIRECTORIES", base.path().to_str().unwrap());
    commit(&dir);
    let address = format!("{}/state", store.stub.url());
    net.set("TF_HTTP_ADDRESS", &address);
    net.ok(&["init"]);
    net.ok(&["apply", "-auto-approve", "-take-over"]);
    // Another root, another TF_HTTP_ADDRESS spelling (a query): the same source.
    app.set("TF_HTTP_ADDRESS", &format!("{address}?token=rotated"));
    app.write(
        "main.tf",
        &format!(
            "terraform {{\n  backend \"http\" {{}}\n}}\n{}",
            config(&["a", "b"])
        ),
    );
    commit(&dir);
    app.ok(&["apply", "-auto-approve"]);
    // As 0.11.2 recorded it (no config_hash): a difference from the environment is not
    // compared; the root that wrote last passes, another is refused by its identity.
    net.exec(
        "UPDATE runs SET provenance_json = json_remove(provenance_json, \
         '$.state_source.config_hash')",
    );
    app.set("TF_HTTP_ADDRESS", &format!("{address}?token=other"));
    app.write(
        "main.tf",
        &format!(
            "terraform {{\n  backend \"http\" {{}}\n}}\n{}",
            config(&["a", "b", "c"])
        ),
    );
    commit(&dir);
    app.ok(&["apply", "-auto-approve"]);
    net.set("TF_HTTP_ADDRESS", &format!("{address}?token=yet-another"));
    net.write(
        "main.tf",
        &format!(
            "terraform {{\n  backend \"http\" {{}}\n}}\n{}",
            config(&["a", "b", "c", "d"])
        ),
    );
    commit(&dir);
    other_root(
        &net.fails(&["apply", "-auto-approve"]),
        &format!("{ID} app"),
        &format!("{ID} net"),
    );
}

// ─── Step 2: the root identity ───

/// Two backend-less roots of one repository, `net` applied: `app`'s plan that deletes `net`'s
/// resource, and any changing apply, `refresh`, `taint` and `state rm`, are refused naming
/// `net`; a plan that only adds is shown; with `OXID_WORKSPACE` each root plans its own.
fn two_backendless_roots(pg: bool) {
    let base = tempfile::tempdir().unwrap();
    let dir = repo(base.path(), "repo", Some(REPO));
    let net = root(base.path(), "repo/net", &config(&["n"]), pg);
    let mut app = root(base.path(), "repo/app", &config(&["a"]), pg).sharing(&net);
    app.set("GIT_CEILING_DIRECTORIES", base.path().to_str().unwrap());
    commit(&dir);
    net.ok(&["init"]);
    net.ok(&["apply", "-auto-approve"]);
    let (recorded, now) = (format!("{ID} net"), format!("{ID} app"));
    other_root(&app.fails(&["plan"]), &recorded, &now);
    for args in [
        &["apply", "-auto-approve"][..],
        &["refresh"],
        &["taint", "terraform_data.n"],
        &["state", "rm", "terraform_data.n"],
    ] {
        other_root(&app.fails(args), &recorded, &now);
    }
    // Adding only: the plan is shown, the apply refused.
    app.write("main.tf", &config(&["n", "a"]));
    commit(&dir);
    let t = app.ok(&["plan"]);
    assert!(t.contains("terraform_data.a"), "{t}");
    other_root(&app.fails(&["apply", "-auto-approve"]), &recorded, &now);
    assert_eq!(net.addresses("default"), ["terraform_data.n"]);
    // A workspace per root: both plan.
    app.set("OXID_WORKSPACE", "app");
    app.ok(&["init"]);
    app.ok(&["apply", "-auto-approve"]);
    net.no_changes();
}

#[test]
fn backendless_roots_of_one_repository() {
    for pg in dbs() {
        two_backendless_roots(pg);
    }
}

/// `net` imported from standard input (a source with no hash), then applied; `app` with a
/// backend on `default`: step 1 cannot compare, step 2 refuses naming `net`.
#[test]
fn a_source_without_a_hash_is_decided_by_the_root() {
    let base = tempfile::tempdir().unwrap();
    let dir = repo(base.path(), "repo", Some(REPO));
    let state = harness::tfstate(base.path(), &["n"], "default");
    let net = root(base.path(), "repo/net", &config(&["n"]), false);
    let store = Store::new(None);
    let mut app = root(
        base.path(),
        "repo/app",
        &format!("{}{}", store.backend(), config(&["n", "a"])),
        false,
    )
    .sharing(&net);
    app.set("GIT_CEILING_DIRECTORIES", base.path().to_str().unwrap());
    commit(&dir);
    harness::ok(net.run_in(&["import", "tfstate", "-"], &[], Some(&state)));
    net.write("main.tf", &config(&["n", "m"]));
    commit(&dir);
    net.ok(&["apply", "-auto-approve"]);
    let (recorded, now) = (format!("{ID} net"), format!("{ID} app"));
    other_root(&app.fails(&["apply", "-auto-approve"]), &recorded, &now);
    for args in [
        &["taint", "terraform_data.n"][..],
        &["refresh"],
        &["destroy", "-auto-approve"],
    ] {
        other_root(&app.fails(args), &recorded, &now);
    }
}

/// Two repositories, both roots at their top level, one database: the second's changing
/// apply is refused naming the first's repository.
#[test]
fn another_repository_is_another_root() {
    let base = tempfile::tempdir().unwrap();
    let one = repo(base.path(), "one", Some("git@github.com:acme/one.git"));
    let two = repo(base.path(), "two", Some("https://github.com/acme/two"));
    let a = root(base.path(), "one", &config(&["a"]), false);
    let mut b = root(base.path(), "two", &config(&["a", "b"]), false).sharing(&a);
    b.set("GIT_CEILING_DIRECTORIES", base.path().to_str().unwrap());
    commit(&one);
    commit(&two);
    a.ok(&["init"]);
    a.ok(&["apply", "-auto-approve"]);
    let t = b.fails(&["apply", "-auto-approve"]);
    other_root(
        &t,
        "url:github.com/acme/one (the top level)",
        "url:github.com/acme/two (the top level)",
    );
}

/// One repository through an SSH host alias (`git@github-work:`) in the second checkout: still
/// refused (oxid cannot tell an alias from another host), but the message names the origin URL
/// as the fix, not OXID_WORKSPACE. Also with the directory typed in another case, which is one
/// root (before, that named OXID_WORKSPACE).
#[test]
fn an_ssh_host_alias_names_the_origin_as_the_fix() {
    for (pa, pb) in [("one", "two"), ("one/net", "two/NET")] {
        let base = tempfile::tempdir().unwrap();
        let one = repo(base.path(), "one", Some("git@github.com:acme/infra.git"));
        let two = repo(base.path(), "two", Some("git@github-work:acme/infra.git"));
        let a = root(base.path(), pa, &config(&["a"]), false);
        let mut b = root(base.path(), pb, &config(&["a", "b"]), false).sharing(&a);
        b.set("GIT_CEILING_DIRECTORIES", base.path().to_str().unwrap());
        commit(&one);
        commit(&two);
        a.ok(&["init"]);
        a.ok(&["apply", "-auto-approve"]);
        let t = b.fails(&["apply", "-auto-approve"]);
        assert!(
            t.contains("same repository through different hosts")
                && t.contains("git remote set-url origin")
                && !t.contains("Set OXID_WORKSPACE"),
            "{pb}: {t}"
        );
    }
}

/// The same root through an `https` and a `git@` remote, its directory typed in another case:
/// one root, nothing refused.
#[test]
fn remote_forms_and_case_are_one_root() {
    let base = tempfile::tempdir().unwrap();
    let one = repo(
        base.path(),
        "one",
        Some("https://GitHub.com/Acme/Infra.git"),
    );
    let two = repo(base.path(), "two", Some("git@github.com:acme/infra.git"));
    let a = root(base.path(), "one/net", &config(&["n"]), false);
    let mut b = root(base.path(), "two/NET", &config(&["m"]), false).sharing(&a);
    b.set("GIT_CEILING_DIRECTORIES", base.path().to_str().unwrap());
    commit(&one);
    commit(&two);
    a.ok(&["init"]);
    a.ok(&["apply", "-auto-approve"]);
    // Two clones' histories differ: the stale-write guard is told so, the root guard is not.
    b.ok(&["plan", "-allow-stale"]);
    b.ok(&["apply", "-auto-approve", "-allow-stale"]);
    assert_eq!(a.addresses("default"), ["terraform_data.m"]);
}

/// `git mv net network`, committed: a whole apply from `network` passes and records it, so
/// destroying plans from there pass; `taint` first, or a targeted apply, is refused.
#[test]
fn a_committed_move_is_accepted_by_a_whole_apply() {
    let base = tempfile::tempdir().unwrap();
    let dir = repo(base.path(), "repo", Some(REPO));
    // The state outside the repository: `git mv` moves the directory whole.
    let db = Root::new(base.path(), "db", "", false);
    let mut net = root(base.path(), "repo/net", &config(&["n"]), false).sharing(&db);
    net.set("GIT_CEILING_DIRECTORIES", base.path().to_str().unwrap());
    commit(&dir);
    net.ok(&["init"]);
    net.ok(&["apply", "-auto-approve"]);
    git(&dir, &["mv", "net", "network"]);
    commit(&dir);
    let mut network = root(base.path(), "repo/network", &config(&["n", "m"]), false).sharing(&net);
    network.set("GIT_CEILING_DIRECTORIES", base.path().to_str().unwrap());
    commit(&dir);
    let (recorded, now) = (format!("{ID} net"), format!("{ID} network"));
    other_root(
        &network.fails(&["taint", "terraform_data.n"]),
        &recorded,
        &now,
    );
    let t = network.fails(&["apply", "-auto-approve", "-target", "terraform_data.m"]);
    other_root(&t, &recorded, &now);
    network.ok(&["apply", "-auto-approve"]);
    network.write("main.tf", &config(&["n"]));
    commit(&dir);
    network.ok(&["plan"]);
    network.ok(&["apply", "-auto-approve"]);
    assert_eq!(network.addresses("default"), ["terraform_data.n"]);
}

/// `git mv net network`, committed, and a whole apply from `network` with no changes: it records
/// the new place, so after `git mv network core` a change applies from `core`.
#[test]
fn a_move_applied_without_changes_is_recorded() {
    let base = tempfile::tempdir().unwrap();
    let dir = repo(base.path(), "repo", Some(REPO));
    let db = Root::new(base.path(), "db", "", false);
    let ceiling = base.path().to_str().unwrap();
    let mut net = root(base.path(), "repo/net", &config(&["n"]), false).sharing(&db);
    net.set("GIT_CEILING_DIRECTORIES", ceiling);
    commit(&dir);
    net.ok(&["init"]);
    net.ok(&["apply", "-auto-approve"]);
    git(&dir, &["mv", "net", "network"]);
    commit(&dir);
    let mut network = root(base.path(), "repo/network", &config(&["n"]), false).sharing(&net);
    network.set("GIT_CEILING_DIRECTORIES", ceiling);
    let t = network.ok(&["apply", "-auto-approve"]);
    assert!(t.contains("No changes"), "{t}");
    git(&dir, &["mv", "network", "core"]);
    commit(&dir);
    let mut core = root(base.path(), "repo/core", &config(&["n", "m"]), false).sharing(&net);
    core.set("GIT_CEILING_DIRECTORIES", ceiling);
    commit(&dir);
    core.ok(&["apply", "-auto-approve"]);
    assert_eq!(
        core.addresses("default"),
        ["terraform_data.m", "terraform_data.n"]
    );
}

/// The same on a copy (imported, never applied): the no-change apply from the new place is
/// accepted and records nothing, so the workspace stays a copy; the first apply that changes
/// something records the new place.
#[test]
fn a_move_applied_without_changes_keeps_a_copy_a_copy() {
    let base = tempfile::tempdir().unwrap();
    let dir = repo(base.path(), "repo", Some(REPO));
    let db = Root::new(base.path(), "db", "", false);
    let ceiling = base.path().to_str().unwrap();
    let mut net = root(base.path(), "repo/net", &config(&["n"]), false).sharing(&db);
    net.set("GIT_CEILING_DIRECTORIES", ceiling);
    commit(&dir);
    net.ok(&["init"]);
    let state = harness::tfstate(base.path(), &["n"], "default");
    harness::ok(net.run_in(&["import", "tfstate", "-"], &[], Some(&state)));
    assert_eq!(net.last_write("default"), "import");
    git(&dir, &["mv", "net", "network"]);
    commit(&dir);
    let mut network = root(base.path(), "repo/network", &config(&["n"]), false).sharing(&net);
    network.set("GIT_CEILING_DIRECTORIES", ceiling);
    let t = network.ok(&["apply", "-auto-approve"]);
    assert!(t.contains("No changes"), "{t}");
    assert_eq!(network.last_write("default"), "import");
    network.write("main.tf", &config(&["n", "m"]));
    commit(&dir);
    network.ok(&["apply", "-auto-approve"]);
    assert_eq!(network.last_write("default"), "apply");
}

/// Roots `b` and `d` of one repository on one workspace, `d` wrote last; `git mv d e`: `b`, there
/// all along, is not where `d` went, so its apply is refused as its plan is, staged and
/// committed, and `d`'s resource stays. Before, the apply destroyed it. `e` takes over by a
/// whole apply.
#[test]
fn a_root_that_was_there_before_is_not_a_move() {
    let base = tempfile::tempdir().unwrap();
    let dir = repo(base.path(), "repo", Some(REPO));
    let db = Root::new(base.path(), "db", "", false);
    let at = |path: &str, names: &[&str]| {
        let mut r = root(base.path(), path, &config(names), false).sharing(&db);
        r.set("GIT_CEILING_DIRECTORIES", base.path().to_str().unwrap());
        r
    };
    let (b, d) = (at("repo/b", &["b"]), at("repo/d", &["d"]));
    commit(&dir);
    d.ok(&["init"]);
    d.ok(&["apply", "-auto-approve"]);
    let (recorded, now) = (format!("{ID} d"), format!("{ID} b"));
    git(&dir, &["mv", "d", "e"]);
    for committed in [false, true] {
        if committed {
            commit(&dir);
        }
        other_root(&b.fails(&["plan"]), &recorded, &now);
        other_root(&b.fails(&["apply", "-auto-approve"]), &recorded, &now);
        assert_eq!(b.addresses("default"), ["terraform_data.d"], "{committed}");
    }
    let e = at("repo/e", &["d", "e"]);
    commit(&dir);
    e.ok(&["apply", "-auto-approve"]);
    assert_eq!(
        b.addresses("default"),
        ["terraform_data.d", "terraform_data.e"]
    );
}

/// A root whose old directory is still there (a copy, not a move) cannot take over by applying.
#[test]
fn a_copy_of_a_root_is_not_a_move() {
    let base = tempfile::tempdir().unwrap();
    let dir = repo(base.path(), "repo", Some(REPO));
    let net = root(base.path(), "repo/net", &config(&["n"]), false);
    let mut copy = root(base.path(), "repo/copy", &config(&["n", "m"]), false).sharing(&net);
    copy.set("GIT_CEILING_DIRECTORIES", base.path().to_str().unwrap());
    commit(&dir);
    net.ok(&["init"]);
    net.ok(&["apply", "-auto-approve"]);
    other_root(
        &copy.fails(&["apply", "-auto-approve"]),
        &format!("{ID} net"),
        &format!("{ID} copy"),
    );
}

/// No identity outside git, or with an origin oxid cannot read: nothing recorded, step 2
/// skipped. A token in the origin is in neither the run's provenance nor the log file.
#[test]
fn unknown_roots_record_nothing_and_tokens_stay_out() {
    let base = tempfile::tempdir().unwrap();
    let identities = |r: &Root| {
        r.query("SELECT CAST(provenance_json AS TEXT) FROM runs WHERE operation = 'apply'")
            .join("\n")
    };
    let plain = root(base.path(), "plain", &config(&["n"]), false);
    plain.ok(&["init"]);
    plain.ok(&["apply", "-auto-approve"]);
    assert!(
        !identities(&plain).contains("root_identity"),
        "{}",
        identities(&plain)
    );
    let odd = repo(base.path(), "odd", Some("ftp://example.com/x.git"));
    let r = root(base.path(), "odd", &config(&["n"]), false);
    commit(&odd);
    r.ok(&["init"]);
    r.ok(&["apply", "-auto-approve"]);
    assert!(
        !identities(&r).contains("root_identity"),
        "{}",
        identities(&r)
    );
    let token = "glcbt-S3CR3T-T0K3N";
    let ci = repo(
        base.path(),
        "ci",
        Some(&format!(
            "https://gitlab-ci-token:{token}@gitlab.example.com/grp/infra.git"
        )),
    );
    let r = root(base.path(), "ci", &config(&["n"]), false);
    commit(&ci);
    let log = base.path().join("oxid.log");
    r.ok(&["init"]);
    r.ok(&[
        "apply",
        "-auto-approve",
        "--log-file",
        log.to_str().unwrap(),
        "-v",
    ]);
    let recorded = identities(&r);
    assert!(
        recorded.contains("url:gitlab.example.com/grp/infra"),
        "{recorded}"
    );
    assert!(!recorded.contains(token), "{recorded}");
    let logged = std::fs::read_to_string(&log).unwrap_or_default();
    assert!(!logged.contains(token), "the token in the log file");
}

/// A saved plan made in `app` for `app`'s workspace is applied; a `net` 0.11.2 wrote (no
/// identity recorded) does not refuse `app`.
#[test]
fn saved_plans_and_older_records_pass() {
    let base = tempfile::tempdir().unwrap();
    let dir = repo(base.path(), "repo", Some(REPO));
    let net = root(base.path(), "repo/net", &config(&["n"]), false);
    let mut app = root(base.path(), "repo/app", &config(&["n", "a"]), false).sharing(&net);
    app.set("GIT_CEILING_DIRECTORIES", base.path().to_str().unwrap());
    commit(&dir);
    net.ok(&["init"]);
    net.ok(&["apply", "-auto-approve"]);
    net.write("main.tf", &config(&["n", "b"]));
    commit(&dir);
    net.ok(&["plan", "-out=p.tfplan"]);
    net.ok(&["apply", "p.tfplan"]);
    // As 0.11.2 left it: no identity on any run.
    net.exec("UPDATE runs SET provenance_json = json_remove(provenance_json, '$.root_identity')");
    app.ok(&["apply", "-auto-approve"]);
    assert_eq!(
        app.addresses("default"),
        ["terraform_data.a", "terraform_data.n"]
    );
}

/// `envs/staging` and `envs/prod`, both `backend "s3" {}` with `-backend-config` at init, one
/// database on `default`: prod's adding plan is shown, its apply and a destroying plan refused.
#[test]
fn partial_configurations_of_two_environments() {
    for pg in dbs() {
        let base = tempfile::tempdir().unwrap();
        let stub = s3(String::new(), &[]);
        let dir = repo(base.path(), "repo", Some(REPO));
        let tf =
            |names: &[&str]| format!("terraform {{\n  backend \"s3\" {{}}\n}}\n{}", config(names));
        let mut staging = root(base.path(), "repo/envs/staging", &tf(&["s"]), pg);
        let mut prod = root(base.path(), "repo/envs/prod", &tf(&["s", "p"]), pg).sharing(&staging);
        for r in [&mut staging, &mut prod] {
            for (k, v) in AWS {
                r.set(k, v);
            }
            r.set("GIT_CEILING_DIRECTORIES", base.path().to_str().unwrap());
        }
        let settings = |key: &str| {
            format!(
                "bucket = \"bkt\"\nkey = \"{key}\"\nregion = \"eu-central-1\"\nuse_path_style = true\nendpoints = {{ s3 = \"{}\" }}\n",
                stub.url()
            )
        };
        staging.write("be.hcl", &settings("staging.tfstate"));
        prod.write("be.hcl", &settings("prod.tfstate"));
        commit(&dir);
        staging.ok(&["init", "-backend-config=be.hcl"]);
        staging.ok(&["apply", "-auto-approve"]);
        let (recorded, now) = (format!("{ID} envs/staging"), format!("{ID} envs/prod"));
        let t = prod.ok(&["plan"]);
        assert!(t.contains("terraform_data.p"), "{t}");
        other_root(&prod.fails(&["apply", "-auto-approve"]), &recorded, &now);
        prod.write("main.tf", &tf(&["p"]));
        commit(&dir);
        other_root(&prod.fails(&["plan"]), &recorded, &now);
        assert_eq!(staging.addresses("default"), ["terraform_data.s"]);
    }
}

/// A recorded root that was never committed (it exists on disk, git tracks nothing there) is
/// not a moved root: another root's plan and apply both refuse, and nothing is destroyed.
/// Likewise a root that was committed and is still on disk though untracked now.
#[test]
fn an_uncommitted_root_is_not_a_move() {
    let base = tempfile::tempdir().unwrap();
    let dir = repo(base.path(), "repo", Some(REPO));
    let a = root(base.path(), "repo/a", &config(&["a"]), false);
    let mut b = root(base.path(), "repo/b", &config(&["b"]), false).sharing(&a);
    b.set("GIT_CEILING_DIRECTORIES", base.path().to_str().unwrap());
    git(&dir, &["add", "b", ".gitignore"]);
    git(&dir, &["commit", "-q", "-m", "b only"]);
    a.ok(&["init"]);
    a.ok(&["apply", "-auto-approve"]);
    let (recorded, now) = (format!("{ID} a"), format!("{ID} b"));
    other_root(&b.fails(&["plan"]), &recorded, &now);
    other_root(&b.fails(&["apply", "-auto-approve"]), &recorded, &now);
    assert_eq!(a.addresses("default"), ["terraform_data.a"]);
    // Committed, then removed from the index but left on disk: still a root, not a move.
    git(&dir, &["add", "a"]);
    git(&dir, &["commit", "-q", "-m", "a"]);
    git(&dir, &["rm", "-q", "--cached", "-r", "a"]);
    git(&dir, &["commit", "-q", "-m", "untrack a"]);
    other_root(&b.fails(&["apply", "-auto-approve"]), &recorded, &now);
    assert_eq!(a.addresses("default"), ["terraform_data.a"]);
}
