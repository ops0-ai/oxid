//! `oxid apply <planfile>`: a plan saved by `plan -out` is applied as it is, without a new plan
//! or a prompt, and refused when it was damaged or anything it was made from has changed.
//! Uses the real hashicorp/null and random providers (downloaded on first use). The Postgres
//! variants run only with `OXID_TEST_PG_URL`.

#[cfg(feature = "postgres")]
mod common;

use std::path::Path;
use std::process::{Command, Output, Stdio};

fn oxid_env(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .env_remove("OXID_WORKSPACE")
        .env_remove("TF_WORKSPACE")
        .env_remove("TF_VAR_v")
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
    assert!(o.status.success(), "command failed:\n{t}");
    t
}

#[track_caller]
fn fails(o: Output, needle: &str) -> String {
    let t = text(&o);
    assert!(!o.status.success(), "command succeeded:\n{t}");
    assert!(t.contains(needle), "expected {needle:?} in:\n{t}");
    t
}

const CONFIG: &str = r#"
terraform {
  required_providers {
    null   = { source = "hashicorp/null", version = "3.2.4" }
    random = { source = "hashicorp/random", version = "3.7.2" }
  }
}
variable "v" {
  type    = string
  default = "one"
}
resource "random_id" "r" {
  byte_length = 4
}
resource "null_resource" "a" {
  triggers = { v = var.v, r = random_id.r.hex }
}
"#;

fn project() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), CONFIG).unwrap();
    dir
}

/// Rewrite the plan file's body with `edit` and, with `rehash`, store the body's new hash and
/// MAC (as only someone who can read the workspace's plan key file can: what the checks behind
/// the MAC are for).
fn edit_plan(file: &Path, edit: impl Fn(&str) -> String, rehash: bool) {
    use hmac::Mac;
    use sha2::Digest;
    let mut v: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(file).unwrap()).unwrap();
    let body = edit(v["body"].as_str().unwrap());
    if rehash {
        v["sha256"] = hex::encode(sha2::Sha256::digest(body.as_bytes())).into();
        let keys = file.parent().unwrap().join(".oxid/oxid.db.plan-keys");
        let key_file = std::fs::read_dir(keys).unwrap().flatten().next().unwrap();
        let key = std::fs::read(key_file.path()).unwrap();
        let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(&key).unwrap();
        mac.update(b"body\0");
        mac.update(body.as_bytes());
        v["body_mac"] = hex::encode(mac.finalize().into_bytes()).into();
    }
    v["body"] = body.into();
    std::fs::write(file, serde_json::to_vec(&v).unwrap()).unwrap();
}

/// Applies a saved plan, with unknown values filled in by the provider, and refuses one whose
/// state, configuration, variables, lock file or workspace changed since it was made.
fn saved_plans_apply_once_and_only_while_current(env: &[(&str, &str)]) {
    let dir = project();
    let d = dir.path();
    let run = |args: &[&str]| oxid_env(d, args, env);
    ok(run(&["init"]));

    // Two plans from the same state: the first applies (no prompt: stdin is closed), the
    // second is then stale.
    let plan = ok(run(&["plan", "-out=p1"]));
    assert!(plan.contains("known after apply"), "{plan}");
    ok(run(&["plan", "-out=p2"]));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(d.join("p1"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    let applied = ok(run(&["apply", "p1"]));
    assert!(applied.contains("2 added"), "{applied}");
    let plan = ok(run(&["plan"]));
    assert!(plan.contains("No changes"), "{plan}");
    let stale = fails(
        run(&["apply", "p2"]),
        "changed in state after this plan was made",
    );
    // Applying the file again cannot help: the fix is a new plan, made the same way, from an
    // up-to-date checkout.
    assert!(
        stale.contains("`oxid plan -out=p2`, then `oxid apply p2`")
            && stale.contains("Pull first")
            && !stale.contains("Re-run apply"),
        "{stale}"
    );
    // Refused before the plan is shown.
    assert!(!stale.contains("execution plan"), "{stale}");
    // In an Atlantis workflow step (PULL_NUM and PLANFILE set), a plan is made by a comment.
    let atlantis: Vec<(&str, &str)> = env
        .iter()
        .copied()
        .chain([("PULL_NUM", "7"), ("PLANFILE", "p2")])
        .collect();
    let stale = fails(oxid_env(d, &["apply", "p2"], &atlantis), "changed in state");
    assert!(stale.contains("comment `atlantis plan`"), "{stale}");

    // A targeted saved plan names its targets in the command to plan again.
    std::fs::write(d.join("main.tf"), CONFIG.replace("\"one\"", "\"two\"")).unwrap();
    ok(run(&["plan", "-target=null_resource.a", "-out=t1"]));
    ok(run(&["plan", "-target=null_resource.a", "-out=t2"]));
    ok(run(&["apply", "t1"]));
    let stale = fails(run(&["apply", "t2"]), "changed in state");
    assert!(
        stale.contains("`oxid plan -target=null_resource.a -out=t2`, then `oxid apply t2`"),
        "{stale}"
    );
    std::fs::write(d.join("main.tf"), CONFIG).unwrap();
    ok(run(&["apply", "-auto-approve"]));

    // The configuration changed.
    ok(run(&["plan", "-out=p"]));
    std::fs::write(d.join("extra.tf"), "resource \"null_resource\" \"b\" {}\n").unwrap();
    fails(
        run(&["apply", "p"]),
        "Saved plan is stale: the configuration",
    );
    std::fs::remove_file(d.join("extra.tf")).unwrap();

    // A variable value changed (here: was set for the plan, not for the apply).
    ok(oxid_env(
        d,
        &["plan", "-out=p"],
        &[env, &[("TF_VAR_v", "two")]].concat(),
    ));
    fails(run(&["apply", "p"]), "variable(s) v have other values");
    // Made with -var and -var-file in another job: the refusal names the options (no values).
    std::fs::write(d.join("v.tfvars"), "v = \"three\"\n").unwrap();
    ok(run(&[
        "plan",
        "-var",
        "v=secret",
        "-var-file=v.tfvars",
        "-out=p",
    ]));
    let t = fails(run(&["apply", "p"]), "variable(s) v have other values");
    assert!(t.contains("made with -var 'v=…' -var-file=v.tfvars"), "{t}");
    assert!(!t.contains("secret") && !t.contains("three"), "{t}");
    std::fs::remove_file(d.join("v.tfvars")).unwrap();

    // The lock file changed.
    ok(run(&["plan", "-out=p"]));
    let lock = d.join(".terraform.lock.hcl");
    let locked = std::fs::read_to_string(&lock).unwrap();
    std::fs::write(&lock, format!("{locked}\n# edited\n")).unwrap();
    fails(run(&["apply", "p"]), "the provider lock file");
    std::fs::write(&lock, locked).unwrap();

    // Another workspace is selected.
    ok(run(&["workspace", "new", "other"]));
    fails(run(&["apply", "p"]), "is a plan for workspace \"default\"");
    ok(run(&["workspace", "select", "default"]));

    // Nothing above changed what the first apply saved.
    let plan = ok(run(&["plan"]));
    assert!(plan.contains("No changes"), "{plan}");
    ok(run(&["apply", "p"]));
}

#[test]
fn saved_plans_apply_once_and_only_while_current_sqlite() {
    saved_plans_apply_once_and_only_while_current(&[]);
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread")]
async fn saved_plans_apply_once_and_only_while_current_postgres() {
    let Some(url) = common::pg_url() else {
        return;
    };
    let schema = format!("oxid_t_{}", uuid::Uuid::new_v4().simple());
    let (u, s) = (url.clone(), schema.clone());
    tokio::task::spawn_blocking(move || {
        saved_plans_apply_once_and_only_while_current(&[
            ("OXID_DATABASE_URL", u.as_str()),
            ("OXID_DATABASE_SCHEMA", s.as_str()),
        ])
    })
    .await
    .unwrap();
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
}

/// A saved plan refused because a resource it only reads changed since (checked in the engine)
/// prints only the refusal, not the plan. Returns the project, whose run history then holds the
/// refusal.
fn stale_read_refusal_prints_only_the_refusal(env: &[(&str, &str)]) -> tempfile::TempDir {
    let dir = project();
    let d = dir.path();
    let run = |args: &[&str]| oxid_env(d, args, env);
    ok(run(&["init"]));
    ok(run(&["apply", "-auto-approve", "-target=random_id.r"]));
    // Creates only `a`, reading `r`, which another run then replaces.
    let plan = ok(run(&["plan", "-out=p"]));
    assert!(plan.contains("Plan: 1 to add"), "{plan}");
    ok(run(&["state", "rm", "random_id.r"]));
    ok(run(&["apply", "-auto-approve", "-target=random_id.r"]));

    let refused = fails(
        run(&["apply", "p"]),
        "random_id.r (read by null_resource.a) changed in state after this plan was made",
    );
    assert!(
        !refused.contains("Plan:") && !refused.contains("will be created"),
        "{refused}"
    );
    dir
}

/// The refused runs' `(error_code, error_message)`: the stale-read refusal, with its message.
#[track_caller]
fn assert_refusal_recorded(rows: &[(String, Option<String>)]) {
    let [(code, Some(message))] = rows else {
        panic!("{rows:?}");
    };
    assert_eq!(code, "plan_stale");
    assert!(
        message.contains("random_id.r (read by null_resource.a) changed in state")
            && message.contains("`oxid plan -out=p`, then `oxid apply p`"),
        "{message}"
    );
}

#[test]
fn stale_read_refusal_prints_and_records_only_the_refusal_sqlite() {
    let dir = stale_read_refusal_prints_only_the_refusal(&[]);
    let o = oxid_env(
        dir.path(),
        &[
            "query",
            "SELECT error_code, error_message FROM runs WHERE status = 'refused'",
            "-f",
            "json",
        ],
        &[],
    );
    assert!(o.status.success(), "{}", text(&o));
    let rows: Vec<serde_json::Value> = serde_json::from_slice(&o.stdout).unwrap();
    let rows: Vec<(String, Option<String>)> = rows
        .iter()
        .map(|r| {
            let s = |k: &str| r[k].as_str().map(String::from);
            (s("error_code").unwrap_or_default(), s("error_message"))
        })
        .collect();
    assert_refusal_recorded(&rows);
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread")]
async fn stale_read_refusal_prints_and_records_only_the_refusal_postgres() {
    let Some(url) = common::pg_url() else {
        return;
    };
    let schema = format!("oxid_t_{}", uuid::Uuid::new_v4().simple());
    let (u, s) = (url.clone(), schema.clone());
    tokio::task::spawn_blocking(move || {
        stale_read_refusal_prints_only_the_refusal(&[
            ("OXID_DATABASE_URL", u.as_str()),
            ("OXID_DATABASE_SCHEMA", s.as_str()),
        ])
    })
    .await
    .unwrap();
    // Read directly: `oxid query` on PostgreSQL needs a query role this test does not set up.
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let rows: Vec<(String, Option<String>)> = sqlx::query_as(&format!(
        "SELECT error_code, error_message FROM {schema}.runs WHERE status = 'refused'"
    ))
    .fetch_all(&pool)
    .await
    .unwrap();
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
    assert_refusal_recorded(&rows);
}

/// A modified or truncated plan file is refused by `apply` and `show`. The hash is integrity,
/// not authenticity: a body edited and re-hashed passes it, and the apply-time provider plan
/// (checked against the saved one) refuses the change instead, before it is made.
#[test]
fn damaged_plan_files_are_refused() {
    let dir = project();
    let d = dir.path();
    ok(oxid_env(d, &["init"], &[]));
    ok(oxid_env(d, &["plan", "-out=p"], &[]));
    let file = d.join("p");
    let saved = std::fs::read(&file).unwrap();
    let shown = ok(oxid_env(d, &["show", "p"], &[]));
    assert!(shown.contains("null_resource.a will be created"), "{shown}");

    edit_plan(&file, |b| b.replace("\"one\"", "\"two\""), false);
    for cmd in ["apply", "show"] {
        fails(oxid_env(d, &[cmd, "p"], &[]), "integrity check failed");
    }

    std::fs::write(&file, &saved[..saved.len() / 2]).unwrap();
    fails(oxid_env(d, &["apply", "p"], &[]), "truncated or corrupt");

    // Rehashed by whoever can write the file, but not re-MACed (no key): refused first.
    let mut v: serde_json::Value = serde_json::from_slice(&saved).unwrap();
    let body = v["body"].as_str().unwrap().replace("\"one\"", "\"two\"");
    {
        use sha2::Digest;
        v["sha256"] = hex::encode(sha2::Sha256::digest(body.as_bytes())).into();
    }
    v["body"] = body.into();
    std::fs::write(&file, v.to_string()).unwrap();
    fails(oxid_env(d, &["apply", "p"], &[]), "its MAC does not check");

    std::fs::write(&file, &saved).unwrap();
    edit_plan(&file, |b| b.replace("\"one\"", "\"two\""), true);
    fails(
        oxid_env(d, &["apply", "p"], &[]),
        "null_resource.a: the change differs from the approved plan",
    );
    let plan = ok(oxid_env(d, &["plan"], &[]));
    assert!(plan.contains("null_resource.a will be created"), "{plan}");

    // Another oxid version made it.
    std::fs::write(&file, &saved).unwrap();
    edit_plan(
        &file,
        |b| b.replacen("\"oxid_version\":\"", "\"oxid_version\":\"0.0.0-", 1),
        true,
    );
    fails(oxid_env(d, &["apply", "p"], &[]), "was made by oxid 0.0.0-");

    // Without a lock file nothing pins the provider versions: `-out` is refused.
    std::fs::remove_file(d.join(".terraform.lock.hcl")).unwrap();
    fails(
        oxid_env(d, &["plan", "-out=p"], &[]),
        "-out needs .terraform.lock.hcl",
    );
}

/// Saved destroy plans and `-target` with a saved plan are refused, not half-applied.
#[test]
fn saved_destroy_plans_and_targets_are_refused() {
    let dir = project();
    let d = dir.path();
    ok(oxid_env(d, &["init"], &[]));
    ok(oxid_env(d, &["plan", "-out=p"], &[]));
    fails(
        oxid_env(d, &["apply", "p", "-target=null_resource.a"], &[]),
        "-target cannot be used with a saved plan",
    );
    // Not a file the HCL loader reads: the plan is not stale.
    std::fs::write(d.join("notes.yml"), "x: 1\n").unwrap();
    ok(oxid_env(d, &["apply", "p"], &[]));
    ok(oxid_env(d, &["plan", "-destroy", "-out=p"], &[]));
    fails(oxid_env(d, &["apply", "p"], &[]), "is a destroy plan");
}

/// Applying a saved plan saves the marks it planned: an attribute set from a sensitive
/// variable stays masked in state, and `oxid show` masks it in the plan.
#[test]
fn saved_plans_keep_sensitive_marks() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(
        d.join("main.tf"),
        r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "3.2.4" }
  }
}
variable "pw" {
  default   = "SuperSecret123"
  sensitive = true
}
resource "null_resource" "n" {
  triggers = { p = var.pw }
}
"#,
    )
    .unwrap();
    ok(oxid_env(d, &["init"], &[]));
    ok(oxid_env(d, &["plan", "-out=p"], &[]));
    let shown = ok(oxid_env(d, &["show", "p"], &[]));
    assert!(!shown.contains("SuperSecret123"), "{shown}");
    ok(oxid_env(d, &["apply", "p"], &[]));
    let state = ok(oxid_env(d, &["state", "show", "null_resource.n"], &[]));
    assert!(!state.contains("SuperSecret123"), "{state}");
    // The mark itself is saved (not only masked by the sensitive variable's value).
    let marks = ok(oxid_env(
        d,
        &[
            "query",
            "SELECT sensitive_attrs FROM resources",
            "-f",
            "json",
        ],
        &[],
    ));
    assert!(marks.contains("triggers"), "{marks}");
}

/// A targeted saved plan applies only its targets, and a saved plan deletes an instance no
/// longer in the configuration.
#[test]
fn saved_targeted_and_orphan_delete_plans_apply() {
    let dir = project();
    let d = dir.path();
    let state = || ok(oxid_env(d, &["state", "list"], &[]));
    ok(oxid_env(d, &["init"], &[]));
    ok(oxid_env(d, &["plan", "-target=random_id.r", "-out=p"], &[]));
    ok(oxid_env(d, &["apply", "p"], &[]));
    let listed = state();
    assert!(listed.contains("random_id.r"), "{listed}");
    assert!(!listed.contains("null_resource.a"), "{listed}");

    ok(oxid_env(d, &["apply", "-auto-approve"], &[]));
    let a =
        "resource \"null_resource\" \"a\" {\n  triggers = { v = var.v, r = random_id.r.hex }\n}";
    assert!(CONFIG.contains(a));
    let without_a = CONFIG.replace(a, "resource \"null_resource\" \"gone\" {}");
    std::fs::write(d.join("main.tf"), without_a).unwrap();
    let plan = ok(oxid_env(d, &["plan", "-out=p"], &[]));
    assert!(plan.contains("null_resource.a will be destroyed"), "{plan}");
    ok(oxid_env(d, &["apply", "p"], &[]));
    let listed = state();
    assert!(!listed.contains("null_resource.a"), "{listed}");
    assert!(listed.contains("null_resource.gone"), "{listed}");
}

/// The apply-time plan of a list is compared element by element with the saved one: an
/// unknown in one element does not let another element change. The saved plan's known
/// element is edited and re-hashed (the hash cannot prevent that).
#[test]
fn list_elements_next_to_unknowns_must_match_the_saved_plan() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(
        d.join("main.tf"),
        r#"
terraform {
  required_providers {
    random = { source = "hashicorp/random", version = "3.7.2" }
  }
}
resource "random_id" "r" {
  byte_length = 4
}
resource "random_shuffle" "s" {
  input = ["keep-me", random_id.r.hex]
}
"#,
    )
    .unwrap();
    ok(oxid_env(d, &["init"], &[]));
    ok(oxid_env(d, &["plan", "-out=p"], &[]));
    edit_plan(&d.join("p"), |b| b.replace("keep-me", "tampered"), true);
    fails(
        oxid_env(d, &["apply", "p"], &[]),
        "random_shuffle.s: the change differs from the approved plan (planned values of input",
    );
}

/// A saved plan records the plan options it was made with (design 0007, 6.4), and the advice
/// to plan again names them.
#[test]
fn saved_plans_record_their_plan_options() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let config = "resource \"terraform_data\" \"a\" {}\nresource \"terraform_data\" \"b\" {}\n";
    std::fs::write(d.join("main.tf"), config).unwrap();
    ok(oxid_env(d, &["init"], &[]));
    ok(oxid_env(
        d,
        &["plan", "-target=terraform_data.a", "-out=p"],
        &[],
    ));
    let file: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(d.join("p")).unwrap()).unwrap();
    let body: serde_json::Value = serde_json::from_str(file["body"].as_str().unwrap()).unwrap();
    assert_eq!(body["targets"], serde_json::json!(["terraform_data.a"]));
    assert_eq!(body["excludes"], serde_json::json!([]));
    assert_eq!(body["replace"], serde_json::json!([]));
    assert_eq!(body["refresh_only"], false);
    assert_eq!(body["ephemeral_variables"], serde_json::json!([]));
    // Made by another oxid, with -refresh-only and -replace: the advice repeats them.
    edit_plan(
        &d.join("p"),
        |b| {
            let mut v: serde_json::Value = serde_json::from_str(b).unwrap();
            v["oxid_version"] = "0.0.1".into();
            v["refresh_only"] = true.into();
            v["replace"] = serde_json::json!(["terraform_data.b"]);
            v.to_string()
        },
        true,
    );
    fails(
        oxid_env(d, &["apply", "p"], &[]),
        "`oxid plan -refresh-only -target=terraform_data.a -replace=terraform_data.b -out=p`",
    );
}

/// Ephemeral variables leave no value or hash in a saved plan: applied with another value it is
/// not stale; without one that has no default, refused with its name (design 0007, 4.1).
#[test]
#[ignore = "needs ephemeral variables (B, C1): refused at load, and C1 keeps their values out of PlanSummary.variables"]
fn saved_plans_need_ephemeral_variables_again() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let config = "variable \"e\" {\n  type      = string\n  ephemeral = true\n}\n\
                  variable \"f\" {\n  type      = string\n  ephemeral = true\n  default   = \"x\"\n}\n\
                  resource \"terraform_data\" \"a\" {}\n";
    std::fs::write(d.join("main.tf"), config).unwrap();
    ok(oxid_env(d, &["init"], &[]));
    let secret = "ephemeral-canary-3b9f";
    ok(oxid_env(
        d,
        &["plan", "-out=p", &format!("-var=e={secret}")],
        &[],
    ));
    let raw = std::fs::read_to_string(d.join("p")).unwrap();
    assert!(!raw.contains(secret));
    let file: serde_json::Value = serde_json::from_str(&raw).unwrap();
    let body: serde_json::Value = serde_json::from_str(file["body"].as_str().unwrap()).unwrap();
    assert_eq!(body["ephemeral_variables"], serde_json::json!(["e", "f"]));
    assert!(body["variables"].get("e").is_none(), "{body}");
    fails(
        oxid_env(d, &["apply", "p"], &[]),
        "ephemeral variable(s) e, which a saved plan does not keep",
    );
    ok(oxid_env(d, &["apply", "p", "-var=e=other"], &[]));
    ok(oxid_env(d, &["plan", "-out=p2", "-var=e=1"], &[]));
    ok(oxid_env(d, &["apply", "p2"], &[("TF_VAR_e", "2")]));
}

/// A replacement applies the create plan checked against the approved plan: it is not planned
/// again, which a provider may answer otherwise (`plan-drift` answers every create plan of the
/// apply process after its first with another `output`).
#[test]
fn a_replacement_applies_the_create_plan_it_checked() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let config = |v: &str| {
        format!("resource \"terraform_data\" \"a\" {{\n  input = \"in\"\n  triggers_replace = \"{v}\"\n}}\n")
    };
    std::fs::write(d.join("main.tf"), config("1")).unwrap();
    ok(oxid_env(d, &["init"], &[]));
    ok(oxid_env(d, &["apply", "-auto-approve"], &[]));
    std::fs::write(d.join("main.tf"), config("2")).unwrap();
    ok(oxid_env(d, &["plan", "-out=p"], &[]));
    let out = ok(oxid_env(
        d,
        &["apply", "p"],
        &[("OXID_TEST_FAULT", "plan-drift:terraform_data")],
    ));
    let o = oxid_env(
        d,
        &[
            "query",
            "SELECT attributes_json FROM resources",
            "-f",
            "json",
        ],
        &[],
    );
    let rows = String::from_utf8_lossy(&o.stdout).to_string();
    ok(o);
    let rows: serde_json::Value =
        serde_json::from_str(rows[rows.find('[').unwrap()..].trim()).unwrap();
    let output = &rows[0]["attributes_json"]["output"];
    assert_eq!(output, "in", "{rows}\n{out}");
}

/// #61: `-allow-other-identity` is recorded in the apply's run, and refused in agent mode.
#[test]
fn allow_other_identity_is_recorded_and_human_only() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(
        d.join("main.tf"),
        "resource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\n",
    )
    .unwrap();
    // A human, or the agent `as_agent` names.
    let run = |args: &[&str], as_agent: bool| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
        cmd.current_dir(d)
            .args(["-c", ".", "-w", ".oxid"])
            .args(args)
            .env("NO_COLOR", "1")
            .env("OXID_AGENT_DETECT", "0")
            .stdin(Stdio::null());
        for k in [
            "OXID_DATABASE_URL",
            "OXID_WORKSPACE",
            "TF_WORKSPACE",
            "OXID_AGENT_ID",
            "AI_AGENT",
            "CLAUDECODE",
        ] {
            cmd.env_remove(k);
        }
        if as_agent {
            cmd.env("OXID_AGENT_ID", "bot");
        }
        cmd.output().unwrap()
    };
    ok(run(&["init"], false));
    ok(run(&["plan", "-out=tfplan"], false));
    fails(
        run(&["apply", "-allow-other-identity", "tfplan"], true),
        "-allow-other-identity",
    );
    ok(run(&["apply", "-allow-other-identity", "tfplan"], false));
    let sql = "SELECT provenance_json FROM runs WHERE operation = 'apply' AND status = 'succeeded'";
    let out = ok(run(&["query", sql, "-f", "json"], false));
    assert!(out.contains("allow_other_identity"), "{out}");
}
