//! Execution order and provider lifecycle against the real hashicorp/null, random and time
//! providers (downloaded and verified on first use, so these tests need network access):
//! create_before_destroy ordering and propagation, apply deadlines, provider shutdown.

use std::path::Path;
use std::process::{Command, Output, Stdio};

fn oxid_cmd(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .env_remove("OXID_TEST_FAULT")
        .stdin(Stdio::null());
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd
}

fn oxid_env(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    oxid_cmd(dir, args, env).output().unwrap()
}

fn oxid(dir: &Path, args: &[&str]) -> Output {
    oxid_env(dir, args, &[])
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

fn project(config: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), config).unwrap();
    dir
}

/// Rows of `oxid query -f json` (empty for "No results.").
fn query(dir: &Path, sql: &str) -> Vec<serde_json::Value> {
    let o = oxid(dir, &["query", sql, "-f", "json"]);
    let stdout = String::from_utf8_lossy(&o.stdout).to_string();
    ok(o);
    match stdout.find('[') {
        Some(start) => serde_json::from_str(stdout[start..].trim()).unwrap(),
        None => Vec::new(),
    }
}

/// The replacement steps saved to history, in the order they were saved.
fn replace_history(dir: &Path) -> Vec<String> {
    query(
        dir,
        "SELECT address, action FROM resource_history \
         WHERE action LIKE 'replace-%' OR action = 'deposed' ORDER BY rowid",
    )
    .iter()
    .map(|r| {
        format!(
            "{} {}",
            r["action"].as_str().unwrap(),
            r["address"].as_str().unwrap()
        )
    })
    .collect()
}

/// The changes saved to history after the first apply (which only creates), in order.
fn change_history(dir: &Path) -> Vec<String> {
    query(
        dir,
        "SELECT address, action FROM resource_history \
         WHERE action IN ('replace-create', 'replace-destroy', 'update', 'delete') ORDER BY rowid",
    )
    .iter()
    .map(|r| {
        format!(
            "{} {}",
            r["action"].as_str().unwrap(),
            r["address"].as_str().unwrap()
        )
    })
    .collect()
}

/// `earlier` was saved before `later` in `history`.
#[track_caller]
fn before(history: &[String], earlier: &str, later: &str) {
    let at = |h: &str| {
        (history.iter().position(|x| x == h)).unwrap_or_else(|| panic!("no {h}: {history:?}"))
    };
    assert!(
        at(earlier) < at(later),
        "{earlier} after {later}: {history:?}"
    );
}

const PROVIDERS: &str = r#"
terraform {
  required_providers {
    null   = { source = "hashicorp/null", version = "3.2.4" }
    random = { source = "hashicorp/random", version = "3.7.2" }
    time   = { source = "hashicorp/time", version = "0.13.1" }
  }
}
variable "k" { default = "one" }
"#;

/// P0-8: a create_before_destroy replacement's old object is destroyed only after what
/// depends on it has moved to the new one (create new, update dependents, destroy old).
#[test]
fn cbd_old_object_is_destroyed_after_its_dependents_are_replaced() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "random_id" "a" {{
  byte_length = 4
  keepers     = {{ k = var.k }}
  lifecycle {{ create_before_destroy = true }}
}}
resource "null_resource" "user" {{
  triggers = {{ a = random_id.a.id }}
}}
# Unrelated and slow: the old object does not wait for it.
resource "time_sleep" "slow" {{
  create_duration = "3s"
  triggers        = {{ k = var.k }}
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let out = ok(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("TF_VAR_k", "two")],
    ));
    let history = replace_history(dir.path());
    let ours: Vec<&String> = history
        .iter()
        .filter(|h| !h.contains("time_sleep"))
        .collect();
    // As `tofu apply`: the dependent's old object goes before the new `a` is created.
    assert_eq!(
        ours,
        [
            "replace-destroy null_resource.user",
            "replace-create random_id.a",
            "replace-create null_resource.user",
            "replace-destroy random_id.a",
        ],
        "{out}"
    );
    let at = |h: &str| history.iter().position(|x| x == h).unwrap();
    assert!(
        at("replace-destroy random_id.a") < at("replace-create time_sleep.slow"),
        "{history:?}"
    );
    assert!(
        out.contains("random_id.a (deposed object): Destroying..."),
        "{out}"
    );
    assert!(query(dir.path(), "SELECT id FROM pending_ops").is_empty());
}

/// P0-8: the old object also waits for what depends on it indirectly (here through a data
/// source), not only for its direct dependents.
#[test]
fn cbd_old_object_waits_for_indirect_dependents() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "random_id" "x" {{
  byte_length = 4
  keepers     = {{ k = var.k }}
  lifecycle {{ create_before_destroy = true }}
}}
data "null_data_source" "d" {{
  inputs = {{ v = random_id.x.id }}
}}
resource "time_sleep" "e" {{
  create_duration = "2s"
  triggers        = {{ v = data.null_data_source.d.outputs["v"] }}
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let out = ok(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("TF_VAR_k", "two")],
    ));
    assert_eq!(
        replace_history(dir.path()),
        // As `tofu apply`: `e`'s old object goes before the new `x` is created.
        [
            "replace-destroy time_sleep.e",
            "replace-create random_id.x",
            "replace-create time_sleep.e",
            "replace-destroy random_id.x",
        ],
        "{out}"
    );
}

/// P0-8: as in Terraform, what a create_before_destroy resource depends on is
/// create_before_destroy too, so an old dependency outlives its dependents' old objects.
#[test]
fn cbd_propagates_to_dependencies() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "random_id" "dep" {{
  byte_length = 4
  keepers     = {{ k = var.k }}
}}
resource "random_id" "user" {{
  byte_length = 4
  keepers     = {{ dep = random_id.dep.id }}
  lifecycle {{ create_before_destroy = true }}
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let out = ok(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("TF_VAR_k", "two")],
    ));
    assert_eq!(
        replace_history(dir.path()),
        [
            "replace-create random_id.dep",
            "replace-create random_id.user",
            "replace-destroy random_id.user",
            "replace-destroy random_id.dep",
        ],
        "{out}"
    );
}

/// As OpenTofu orders a delete-then-create replacement: what depends on it and is destroyed
/// too (replaced, or removed from the configuration) goes first, so `n` is destroyed before
/// `p` and created after it; a dependent destroyed goes before an in-place update of what it
/// depends on as well. Order checked with `tofu apply -json` on the same configuration.
#[test]
fn dependents_are_destroyed_before_what_they_depend_on() {
    let dir = project(&format!(
        r#"{PROVIDERS}
variable "keep" {{ default = true }}
resource "random_id" "p" {{
  byte_length = 4
  keepers     = {{ k = var.k }}
}}
resource "null_resource" "n" {{
  triggers = {{ p = random_id.p.id }}
}}
resource "null_resource" "c" {{
  triggers = {{ n = null_resource.n.id }}
}}
# Updated in place after p is replaced.
resource "terraform_data" "u" {{
  input = random_id.p.id
}}
# Removed from the configuration.
resource "null_resource" "gone" {{
  count    = var.keep ? 1 : 0
  triggers = {{ p = random_id.p.id }}
}}
# Updated in place, with a dependent replaced and one removed.
resource "terraform_data" "t" {{
  input = var.k
}}
resource "null_resource" "b" {{
  triggers = {{ t = terraform_data.t.id, k = var.k }}
}}
resource "null_resource" "gone_t" {{
  count    = var.keep ? 1 : 0
  triggers = {{ t = terraform_data.t.id }}
}}
module "a" {{
  source = "./a"
  k      = var.k
}}
module "b" {{
  source = "./b"
  p      = module.a.id
}}
"#
    ));
    let module = |name: &str, src: &str| {
        std::fs::create_dir(dir.path().join(name)).unwrap();
        std::fs::write(dir.path().join(name).join("main.tf"), src).unwrap();
    };
    module(
        "a",
        r#"variable "k" {}
resource "random_id" "p" {
  byte_length = 4
  keepers     = { k = var.k }
}
output "id" { value = random_id.p.id }
"#,
    );
    module(
        "b",
        r#"variable "p" {}
resource "null_resource" "n" { triggers = { p = var.p } }
"#,
    );
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let out = ok(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("TF_VAR_k", "two"), ("TF_VAR_keep", "false")],
    ));
    let h = change_history(dir.path());
    let chain = [
        "replace-destroy null_resource.c",
        "replace-destroy null_resource.n",
        "replace-destroy random_id.p",
        "replace-create random_id.p",
        "replace-create null_resource.n",
        "replace-create null_resource.c",
    ];
    for pair in chain.windows(2) {
        before(&h, pair[0], pair[1]);
    }
    before(
        &h,
        "delete null_resource.gone[0]",
        "replace-destroy random_id.p",
    );
    before(&h, "replace-create random_id.p", "update terraform_data.u");
    before(
        &h,
        "replace-destroy null_resource.b",
        "update terraform_data.t",
    );
    before(
        &h,
        "update terraform_data.t",
        "replace-create null_resource.b",
    );
    before(
        &h,
        "delete null_resource.gone_t[0]",
        "update terraform_data.t",
    );
    let modules = [
        "replace-destroy module.b.null_resource.n",
        "replace-destroy module.a.random_id.p",
        "replace-create module.a.random_id.p",
        "replace-create module.b.null_resource.n",
    ];
    for pair in modules.windows(2) {
        before(&h, pair[0], pair[1]);
    }
    assert!(
        out.contains("null_resource.n (destroy): Destroying..."),
        "{out}"
    );
    assert!(
        out.contains("Resources: 6 added, 2 changed, 8 destroyed."),
        "{out}"
    );
    assert!(query(dir.path(), "SELECT id FROM pending_ops").is_empty());
    ok(oxid_env(
        dir.path(),
        &["plan", "--detailed-exitcode"],
        &[("TF_VAR_k", "two"), ("TF_VAR_keep", "false")],
    ));
}

/// When the dependent's destroy fails, nothing it depends on is replaced, and the run records
/// the failure.
#[test]
fn a_failed_dependent_destroy_stops_the_replacement() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "random_id" "p" {{
  byte_length = 4
  keepers     = {{ k = var.k }}
}}
resource "null_resource" "n" {{
  triggers = {{ p = random_id.p.id }}
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let out = fails(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[
            ("TF_VAR_k", "two"),
            ("OXID_TEST_FAULT", "apply-diagnostic:null_resource"),
        ],
    ));
    assert!(change_history(dir.path()).is_empty(), "{out}");
    let failed = query(
        dir.path(),
        "SELECT resource_address, error_message FROM run_resources WHERE status = 'failed'",
    );
    assert_eq!(failed.len(), 1, "{failed:?}\n{out}");
    assert_eq!(failed[0]["resource_address"], "null_resource.n");
    let error = failed[0]["error_message"].as_str().unwrap();
    assert!(error.contains("injected apply error"), "{error}");
    assert!(query(dir.path(), "SELECT id FROM pending_ops").is_empty());
}

/// P0-8: when a dependent fails, the old object it may still use is kept (in history as
/// `deposed`, journaled as a pending replace-destroy), not destroyed under it.
#[test]
fn cbd_old_object_is_kept_when_a_dependent_fails() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "random_id" "a" {{
  byte_length = 4
  keepers     = {{ k = var.k }}
  lifecycle {{ create_before_destroy = true }}
}}
# Created by the second apply, after the new `a` (a replaced dependent would fail destroying
# its old object first, before `a` is replaced).
resource "null_resource" "user" {{
  count    = var.k == "two" ? 1 : 0
  triggers = {{ a = random_id.a.id }}
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let out = fails(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[
            ("TF_VAR_k", "two"),
            ("OXID_TEST_FAULT", "apply-diagnostic:null_resource"),
        ],
    ));
    let history = replace_history(dir.path());
    assert!(
        !history.contains(&"replace-destroy random_id.a".to_string()),
        "{history:?}\n{out}"
    );
    assert!(
        history.contains(&"deposed random_id.a".to_string()),
        "{history:?}\n{out}"
    );
    let pending = query(dir.path(), "SELECT address, action FROM pending_ops");
    assert!(
        pending
            .iter()
            .any(|p| p["address"] == "random_id.a" && p["action"] == "replace-destroy"),
        "{pending:?}\n{out}"
    );
}

/// P0-9: no 600 s cut. oxid waits for the resource's configured `timeouts` (the provider
/// enforces them) plus a grace period, or a day when none is set.
#[test]
fn apply_deadline_follows_the_resource_timeouts() {
    use oxid::provider::protocol::apply_deadline;
    use serde_json::json;
    let obj = json!({"id": "x"});
    let mins = |d: std::time::Duration| d.as_secs() / 60;
    let config = json!({"timeouts": {"create": "90m", "update": null, "delete": "2h"}});
    // The configured value plus 10 minutes' grace
    assert_eq!(mins(apply_deadline("t", None, Some(&obj), &config)), 100);
    assert_eq!(mins(apply_deadline("t", Some(&obj), None, &config)), 130);
    // No value for the operation and no `default`: a day
    assert_eq!(
        mins(apply_deadline("t", Some(&obj), Some(&obj), &config)),
        24 * 60
    );
    let config = json!({"timeouts": [{"default": "45m"}]});
    assert_eq!(
        mins(apply_deadline("t", Some(&obj), Some(&obj), &config)),
        55
    );
    assert_eq!(
        mins(apply_deadline("t", None, Some(&obj), &json!({}))),
        24 * 60
    );
}

/// P0-9: an apply that outlives oxid's deadline is not lost: its journal row stays, the next
/// plan reports it and the next apply refuses to create the object a second time: the address
/// is quarantined (0.11.4) until `oxid state pending reconcile`, which cannot read a create back
/// and records the person's `-absent`.
#[test]
fn apply_past_its_deadline_stays_journaled() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "time_sleep" "slow" {{ create_duration = "4s" }}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let out = fails(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("OXID_TEST_FAULT", "apply-timeout:time_sleep")],
    ));
    assert!(out.contains("got no answer within 1s"), "{out}");
    let pending = query(dir.path(), "SELECT address, action FROM pending_ops");
    assert_eq!(pending.len(), 1, "{pending:?}\n{out}");
    assert_eq!(pending[0]["address"], "time_sleep.slow");
    assert_eq!(pending[0]["action"], "create");
    let plan = fails(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("time_sleep.slow (create, run"), "{plan}");
    let again = fails(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(
        again.contains("Refusing to change time_sleep.slow")
            && again.contains("oxid state pending reconcile time_sleep.slow"),
        "{again}"
    );
    let human = [("OXID_AGENT_DETECT", "0")];
    let reconcile = [
        "state",
        "pending",
        "reconcile",
        "time_sleep.slow",
        "-absent",
    ];
    let out = ok(oxid_env(dir.path(), &reconcile, &human));
    assert!(out.contains("Reconciled time_sleep.slow"), "{out}");
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
}

/// An interrupt with `-parallelism=1`: only the instance that started is shown "Creating...",
/// not those still waiting for their turn (they never start).
#[cfg(unix)]
#[test]
fn an_interrupt_shows_only_what_started() {
    use std::io::{BufRead, BufReader};
    let dir = project(&format!(
        "{PROVIDERS}\nresource \"time_static\" \"a\" {{\n  count = 3\n}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    let fault = [("OXID_TEST_FAULT", "apply-cancelled:time_static")];
    let args = ["apply", "--auto-approve", "-parallelism=1"];
    let mut child = oxid_cmd(dir.path(), &args, &fault)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while query(dir.path(), "SELECT id FROM pending_ops").is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "the create never started"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    // SAFETY: signals the oxid process this test started.
    unsafe { libc::kill(child.id() as i32, libc::SIGINT) };
    let out: Vec<String> = lines.map_while(Result::ok).collect();
    let o = child.wait_with_output().unwrap();
    assert_eq!(o.status.code(), Some(130), "{out:?}");
    let started: Vec<&String> = out.iter().filter(|l| l.contains("Creating...")).collect();
    assert_eq!(started.len(), 1, "{out:?}");
    assert_eq!(query(dir.path(), "SELECT id FROM pending_ops").len(), 1);
}

/// A create interrupted while in flight whose provider answers with an error and no object (the
/// Google provider's "context has been cancelled", after which the cloud may still finish it)
/// keeps its journal row: inspect lists it, plans warn and name `oxid import`, applies refuse
/// (`quarantined`, no second create) until `reconcile -absent` or an import resolves it. Before,
/// the row was cleared and nothing said the object may exist. `apply-cancelled` answers so once
/// the interrupt comes.
#[cfg(unix)]
#[test]
fn an_interrupted_create_with_no_object_stays_pending() {
    use std::io::{BufRead, BufReader};
    let addr = "time_static.a";
    for resolve in ["absent", "import"] {
        let dir = project(&format!(
            "{PROVIDERS}\nresource \"time_static\" \"a\" {{}}\n"
        ));
        ok(oxid(dir.path(), &["init"]));
        let fault = [("OXID_TEST_FAULT", "apply-cancelled:time_static")];
        let mut child = oxid_cmd(dir.path(), &["apply", "--auto-approve"], &fault)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let lines = BufReader::new(child.stdout.take().unwrap()).lines();
        // The journal row is written just before the provider call.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while query(dir.path(), "SELECT id FROM pending_ops").is_empty() {
            assert!(
                std::time::Instant::now() < deadline,
                "the create never started"
            );
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        // SAFETY: signals the oxid process this test started.
        unsafe { libc::kill(child.id() as i32, libc::SIGINT) };
        let rest: Vec<String> = lines.map_while(Result::ok).collect();
        let o = child.wait_with_output().unwrap();
        let stderr = String::from_utf8_lossy(&o.stderr);
        assert_eq!(o.status.code(), Some(130), "{stderr}\n{rest:?}");
        assert!(
            stderr.contains("may have made the object anyway"),
            "{stderr}"
        );
        // Not "Apply complete!": the run was interrupted.
        let summary = rest.iter().find(|l| l.contains("Resources:"));
        assert!(
            summary.is_some_and(|l| l.starts_with("Apply interrupted.")),
            "{rest:?}"
        );
        assert!(query(dir.path(), "SELECT address FROM resources").is_empty());
        let pending = query(dir.path(), "SELECT address, action FROM pending_ops");
        assert_eq!(pending.len(), 1, "{pending:?}\n{stderr}");
        assert_eq!(pending[0]["address"], addr);
        assert_eq!(pending[0]["action"], "create");

        // Reconcile cannot read a create with no id: inspect and apply name what resolves it.
        let absent = "`oxid state pending reconcile time_static.a -absent`";
        let import = "`oxid import resource time_static.a <id>`";
        let out = text(&oxid(dir.path(), &["state", "pending", "inspect"]));
        assert!(out.contains(addr), "{out}");
        assert!(out.contains(absent) && out.contains(import), "{out}");
        assert!(!out.contains("oxid:unknown"), "{out}");
        // The plan is refused as the apply is, not shown as a create (or an import) to apply.
        let o = oxid(dir.path(), &["plan", "-detailed-exitcode"]);
        let out = text(&o);
        assert_eq!(o.status.code(), Some(1), "{out}");
        assert!(out.contains("oxid import resource time_static.a"), "{out}");
        assert!(out.contains("Refusing to change time_static.a"), "{out}");
        let config = std::fs::read_to_string(dir.path().join("main.tf")).unwrap();
        let block = "import {\n  to = time_static.a\n  id = \"2020-02-12T06:36:13Z\"\n}\n";
        // Refused before the import read: an id the provider cannot read is not the error.
        let bad = "import {\n  to = time_static.a\n  id = \"not-a-time\"\n}\n";
        std::fs::write(dir.path().join("main.tf"), format!("{config}{bad}")).unwrap();
        let out = fails(oxid(dir.path(), &["plan"]));
        assert!(out.contains("Refusing to change time_static.a"), "{out}");
        std::fs::write(dir.path().join("main.tf"), format!("{config}{block}")).unwrap();
        let out = fails(oxid(dir.path(), &["plan", "-json"]));
        assert!(out.contains("\"quarantined\""), "{out}");
        std::fs::write(dir.path().join("main.tf"), config).unwrap();
        let out = fails(oxid(dir.path(), &["apply", "--auto-approve", "-json"]));
        assert!(out.contains("\"quarantined\""), "{out}");
        // The refusal itself, not only the plan warning before it.
        let refusal = "its id never came back: if it exists, `oxid import resource time_static.a \
                       <id>`; if not, `oxid state pending reconcile time_static.a -absent`.";
        assert!(out.contains(refusal), "{out}");
        assert!(query(dir.path(), "SELECT address FROM resources").is_empty());
        // Its run's errored file may hold the object: recovering it comes first.
        let run = query(dir.path(), "SELECT run_id FROM pending_ops")[0]["run_id"]
            .as_str()
            .unwrap()
            .to_string();
        let errored = dir.path().join(format!(".oxid/errored-{run}.json"));
        std::fs::write(&errored, "{}").unwrap();
        let out = text(&oxid(dir.path(), &["state", "pending", "inspect"]));
        assert!(out.contains("`oxid state recover .oxid/errored-"), "{out}");
        let out = fails(oxid(dir.path(), &["apply", "--auto-approve"]));
        assert!(
            out.contains("which may hold the object: run `oxid state recover"),
            "{out}"
        );
        std::fs::remove_file(&errored).unwrap();

        let human = [("OXID_AGENT_DETECT", "0")];
        match resolve {
            "absent" => {
                let reconcile = ["state", "pending", "reconcile", addr, "-absent"];
                ok(oxid_env(dir.path(), &reconcile, &human));
                assert!(query(dir.path(), "SELECT id FROM pending_ops").is_empty());
                ok(oxid(dir.path(), &["apply", "--auto-approve"]));
            }
            _ => {
                let import = ["import", "resource", addr, "2020-02-12T06:36:13Z"];
                ok(oxid_env(dir.path(), &import, &human));
                assert!(query(dir.path(), "SELECT id FROM pending_ops").is_empty());
            }
        }
        let state = query(dir.path(), "SELECT address FROM resources");
        assert_eq!(state.len(), 1, "{state:?}");
    }
}

/// P1-5: a create_before_destroy replacement (set or propagated) is shown as Terraform shows
/// it: `+/-` ("create replacement and then destroy"), JSON actions `["create", "delete"]`.
#[test]
fn cbd_replacements_are_planned_as_create_then_delete() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "random_id" "dep" {{
  byte_length = 4
  keepers     = {{ k = var.k }}
}}
resource "random_id" "user" {{
  byte_length = 4
  keepers     = {{ dep = random_id.dep.id }}
  lifecycle {{ create_before_destroy = true }}
}}
resource "random_id" "plain" {{
  byte_length = 4
  keepers     = {{ k = var.k }}
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let env = [("TF_VAR_k", "two")];
    let plan = ok(oxid_env(dir.path(), &["plan"], &env));
    assert!(
        plan.contains("+/- create replacement and then destroy"),
        "{plan}"
    );
    assert!(
        plan.contains("-/+ destroy and then create replacement"),
        "{plan}"
    );
    for (name, symbol) in [("dep", "+/-"), ("user", "+/-"), ("plain", "-/+")] {
        let line = format!("{symbol} resource \"random_id\" \"{name}\"");
        assert!(plan.contains(&line), "{line}\n{plan}");
    }

    let o = oxid_env(dir.path(), &["plan", "--json"], &env);
    let json: serde_json::Value =
        serde_json::from_slice(&o.stdout).unwrap_or_else(|_| panic!("{}", text(&o)));
    let actions = |address: &str| {
        json["resource_changes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["address"] == address)
            .unwrap()["change"]["actions"]
            .clone()
    };
    assert_eq!(
        actions("random_id.dep"),
        serde_json::json!(["create", "delete"])
    );
    assert_eq!(
        actions("random_id.user"),
        serde_json::json!(["create", "delete"])
    );
    assert_eq!(
        actions("random_id.plain"),
        serde_json::json!(["delete", "create"])
    );
}

/// Pids of the child processes of `parent` (`pgrep -P`).
#[cfg(unix)]
fn children_of(parent: u32) -> Vec<i32> {
    let o = Command::new("pgrep")
        .args(["-P", &parent.to_string()])
        .output()
        .unwrap();
    String::from_utf8_lossy(&o.stdout)
        .split_whitespace()
        .map(|p| p.parse().unwrap())
        .collect()
}

#[cfg(unix)]
fn alive(pids: &[i32]) -> Vec<i32> {
    // SAFETY: signal 0 only checks that the process exists.
    pids.iter()
        .copied()
        .filter(|&p| unsafe { libc::kill(p, 0) } == 0)
        .collect()
}

/// Wait up to `secs` for `done`.
fn wait_for(secs: u64, mut done: impl FnMut() -> bool) -> bool {
    let until = std::time::Instant::now() + std::time::Duration::from_secs(secs);
    while std::time::Instant::now() < until {
        if done() {
            return true;
        }
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
    done()
}

/// P1-6: a provider does not outlive an oxid killed with SIGKILL (only oxid's pid, as an
/// OOM kill or a CI runner does), which runs no cleanup.
#[cfg(unix)]
#[test]
fn providers_die_when_oxid_is_killed() {
    use std::io::{BufRead, BufReader};
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "time_sleep" "slow" {{ create_duration = "60s" }}
resource "null_resource" "after" {{
  triggers = {{ t = time_sleep.slow.id }}
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    // The null provider sits idle (no call in flight to cancel) while time_sleep runs.
    let mut child = oxid_cmd(dir.path(), &["apply", "--auto-approve"], &[])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    // Kept open until oxid is killed: a closed stdout would end it first.
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let started = lines
        .by_ref()
        .map_while(Result::ok)
        .any(|l| l.contains("time_sleep.slow: Creating"));
    assert!(started, "apply never started time_sleep.slow");
    let spawned = children_of(child.id());
    assert!(!spawned.is_empty(), "no provider running");
    // SAFETY: signals the oxid process this test started.
    unsafe { libc::kill(child.id() as i32, libc::SIGKILL) };
    child.wait().unwrap();
    drop(lines);
    let gone = wait_for(10, || alive(&spawned).is_empty());
    let left = alive(&spawned);
    for &pid in &left {
        // SAFETY: cleanup of what this test's oxid started.
        unsafe { libc::kill(pid, libc::SIGKILL) };
    }
    assert!(gone, "processes oxid started outlived it: {left:?}");
}

/// P1-6: a provider that never answers Stop does not hang oxid's exit: it is killed after a
/// bounded wait.
#[test]
fn a_provider_that_ignores_stop_does_not_hang_exit() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "null_resource" "a" {{}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let mut child = oxid_cmd(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("OXID_TEST_FAULT", "stop-hang:any")],
    )
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .spawn()
    .unwrap();
    let exited = wait_for(60, || child.try_wait().unwrap().is_some());
    if !exited {
        let _ = child.kill();
    }
    assert!(
        exited,
        "oxid still waiting for the provider to stop after 60s"
    );
    assert!(child.wait().unwrap().success());
}

/// The destroy preview (`plan --destroy`) refuses `prevent_destroy` exactly as `destroy`
/// does: up front, naming the same instance, not as one of several planning failures.
#[test]
fn plan_destroy_reports_prevent_destroy_like_destroy() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "null_resource" "keep" {{
  lifecycle {{ prevent_destroy = true }}
}}
resource "null_resource" "many" {{
  count = 2
  lifecycle {{ prevent_destroy = true }}
}}
resource "null_resource" "user" {{
  triggers = {{ k = null_resource.keep.id }}
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let refusal = |out: &str| {
        out.lines()
            .find(|l| l.contains("Instance cannot be destroyed"))
            .map(|l| l.trim().trim_start_matches("Error: ").to_string())
    };
    let plan = fails(oxid(dir.path(), &["plan", "--destroy"]));
    let destroy = fails(oxid(dir.path(), &["destroy", "--auto-approve"]));
    assert!(refusal(&destroy).is_some(), "{destroy}");
    assert_eq!(refusal(&plan), refusal(&destroy), "{plan}\n---\n{destroy}");
    assert!(!plan.contains("plan failed"), "{plan}");
}

/// A create or update answered with no object and no error is a provider error (Terraform:
/// "Provider produced invalid object"): a create_before_destroy old object is then not
/// destroyed, since no replacement exists; it stays the object in state.
#[test]
fn a_replacement_with_no_object_keeps_the_old_one() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "random_id" "a" {{
  byte_length = 4
  keepers     = {{ k = var.k }}
  lifecycle {{ create_before_destroy = true }}
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let id = |dir: &Path| query(dir, "SELECT attributes_json FROM resources")[0].clone();
    let before = id(dir.path());
    let out = fails(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[
            ("TF_VAR_k", "two"),
            ("OXID_TEST_FAULT", "apply-null-state:random_id"),
        ],
    ));
    assert!(out.contains("Provider produced invalid object"), "{out}");
    assert_eq!(id(dir.path()), before, "{out}");
    let history = replace_history(dir.path());
    assert!(
        !history.contains(&"replace-destroy random_id.a".to_string()),
        "{history:?}\n{out}"
    );
}

/// A create answered with no object keeps its journal row (the provider may have made an
/// object it did not return; the next run reports it). An update's object is still the row
/// in state, so its journal row goes.
#[test]
fn a_create_or_update_with_no_object_fails_and_journals_the_create() {
    let config = |duration: &str| {
        format!(
            r#"{PROVIDERS}
resource "time_sleep" "t" {{ create_duration = "{duration}" }}
"#
        )
    };
    let fault = [("OXID_TEST_FAULT", "apply-null-state:time_sleep")];
    let pending = |dir: &Path| query(dir, "SELECT address, action FROM pending_ops");

    let dir = project(&config("0s"));
    ok(oxid(dir.path(), &["init"]));
    let out = fails(oxid_env(dir.path(), &["apply", "--auto-approve"], &fault));
    assert!(out.contains("Provider produced invalid object"), "{out}");
    let rows = pending(dir.path());
    assert_eq!(rows.len(), 1, "{rows:?}\n{out}");
    assert_eq!(rows[0]["address"], "time_sleep.t");
    assert_eq!(rows[0]["action"], "create");

    let dir = project(&config("0s"));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    std::fs::write(dir.path().join("main.tf"), config("1s")).unwrap();
    let out = fails(oxid_env(dir.path(), &["apply", "--auto-approve"], &fault));
    assert!(out.contains("no object (null) for the update"), "{out}");
    assert!(pending(dir.path()).is_empty(), "{out}");
}

/// On the first interrupt providers are sent Stop (so they can cancel calls in flight), as
/// Terraform does; a call in flight still answers, and what it answers is saved.
#[cfg(unix)]
#[test]
fn first_interrupt_sends_stop_to_providers() {
    use std::io::{BufRead, BufReader};
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "time_sleep" "slow" {{ create_duration = "4s" }}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let log = dir.path().join("oxid.log");
    let mut child = oxid_cmd(
        dir.path(),
        &[
            "apply",
            "--auto-approve",
            "--log-file",
            log.to_str().unwrap(),
        ],
        &[],
    )
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let started = lines
        .by_ref()
        .map_while(Result::ok)
        .any(|l| l.contains("time_sleep.slow: Creating"));
    assert!(started, "apply never started time_sleep.slow");
    // "Creating..." is printed before the operation starts, and an interrupt in between skips
    // it: wait until its journal row, written just before the call to the provider, exists.
    let db = dir.path().join(".oxid/oxid.db");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while rusqlite::Connection::open(&db)
        .and_then(|c| {
            c.query_row("SELECT COUNT(*) FROM pending_ops", [], |r| {
                r.get::<_, i64>(0)
            })
        })
        .unwrap_or(0)
        == 0
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the create never started"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    // SAFETY: signals the oxid process this test started.
    unsafe { libc::kill(child.id() as i32, libc::SIGINT) };
    let rest: Vec<String> = lines.map_while(Result::ok).collect();
    let o = child.wait_with_output().unwrap();
    let stderr = String::from_utf8_lossy(&o.stderr);
    assert_eq!(o.status.code(), Some(130), "{stderr}\n{rest:?}");
    assert!(
        stderr.contains("providers are asked to stop the operations in progress"),
        "{stderr}"
    );
    let logged = std::fs::read_to_string(&log).unwrap();
    assert!(logged.contains("sending Stop to the provider"), "{logged}");
    // The call in flight answers, and its outcome is saved: the provider either finished the
    // create (saved in state, nothing journaled) or cancelled it on Stop (the time provider does
    // once the call has reached it) with no object. A cancelled create may still have made its
    // object (a cloud API that finished anyway), so its journal row stays: `state pending
    // inspect` lists it, plans warn, and applies refuse the address until it is reconciled
    // (`an_interrupted_create_with_no_object_stays_pending` makes this branch certain).
    let state = query(dir.path(), "SELECT address FROM resources");
    let pending = query(dir.path(), "SELECT address, action FROM pending_ops");
    let shown = format!("{rest:?}");
    match state.len() {
        1 => {
            assert_eq!(state[0]["address"], "time_sleep.slow");
            assert!(pending.is_empty(), "{pending:?}");
        }
        0 => {
            assert!(shown.contains("time_sleep.slow: FAILED"), "{shown}");
            assert_eq!(pending.len(), 1, "{pending:?}\n{stderr}");
            assert_eq!(pending[0]["address"], "time_sleep.slow");
            assert_eq!(pending[0]["action"], "create");
            let out = text(&oxid(dir.path(), &["state", "pending", "inspect"]));
            assert!(out.contains("time_sleep.slow"), "{out}");
            let out = fails(oxid(dir.path(), &["plan"]));
            assert!(
                out.contains("oxid import resource time_sleep.slow"),
                "{out}"
            );
        }
        _ => panic!("{state:?}"),
    }
}
