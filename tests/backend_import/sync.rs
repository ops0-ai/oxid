//! `oxid sync` side by side with tofu: from standard input, into a new
//! workspace; a synced workspace is a mirror until `apply -take-over`; a workspace oxid owns
//! is never overwritten by a sync; a lineage change needs -adopt-lineage (A5).

use crate::harness::*;

#[test]
fn sync_from_stdin_mirror_and_take_over() {
    let root = tempfile::tempdir().unwrap();
    let (dir, state) = project(root.path(), "app", &config(&["a", "b"]));
    let tf = tfstate(root.path(), &["a", "b"], "default");
    // No .oxid yet: sync creates the database and workspace `net`.
    let net = [("OXID_WORKSPACE", "net")];
    ok(oxid_stdin(&dir, &state, &["sync", "-"], &net, Some(&tf)));
    assert_eq!(addresses(&dir, &state, &net).len(), 2);
    // Again (tofu applied meanwhile): fine, it is a mirror.
    ok(oxid_stdin(&dir, &state, &["sync", "-"], &net, Some(&tf)));
    // A mirror is written by sync only.
    let t = fails(oxid(&dir, &state, &["apply", "-auto-approve"], &net));
    assert!(t.contains("oxid apply -take-over"), "{t}");
    let t = fails(oxid(
        &dir,
        &state,
        &["state", "rm", "terraform_data.a"],
        &net,
    ));
    assert!(t.contains("mirrors"), "{t}");
    // Synced from standard input: piped again to keep it current.
    assert!(
        t.contains("`tofu state pull | oxid sync -` keeps it current"),
        "{t}"
    );
    // Plan and query work on a mirror.
    ok(oxid(&dir, &state, &["plan"], &net));
    // Synced from standard input, with no state oxid can read where the configuration says:
    // the take-over cannot check the live state, so it needs -force.
    let t = fails(oxid(
        &dir,
        &state,
        &["apply", "-auto-approve", "-take-over"],
        &net,
    ));
    assert!(t.contains("Compare the serials by hand"), "{t}");
    // Taken over: oxid owns it, even though nothing changed.
    ok(oxid(
        &dir,
        &state,
        &["apply", "-auto-approve", "-take-over", "-force"],
        &net,
    ));
    ok(oxid(&dir, &state, &["apply", "-auto-approve"], &net));
    // A leftover post-apply sync job is refused now.
    let t = fails(oxid_stdin(&dir, &state, &["sync", "-"], &net, Some(&tf)));
    assert!(t.contains("oxid owns workspace \"net\""), "{t}");
}

#[test]
fn sync_refuses_another_lineage_unless_adopted() {
    let root = tempfile::tempdir().unwrap();
    let (dir, state) = project(root.path(), "app", &config(&["a"]));
    let first = tfstate(root.path(), &["a"], "default");
    ok(oxid_stdin(&dir, &state, &["sync", "-"], &[], Some(&first)));
    // Another project piping into the same `default`: another lineage, refused.
    let other = tfstate(root.path(), &["b"], "default");
    let o = oxid_stdin(&dir, &state, &["sync", "-"], &[], Some(&other));
    let t = fails(o);
    assert!(t.contains("-adopt-lineage"), "{t}");
    assert_eq!(addresses(&dir, &state, &[]), ["terraform_data.a"]);
    // A lineage changed by `tofu init -migrate-state`: adopted on request, and recorded.
    let migrated = first.replacen("\"lineage\": \"", "\"lineage\": \"0", 1);
    let migrated = match migrated == first {
        true => first.replacen("\"lineage\":\"", "\"lineage\":\"0", 1),
        false => migrated,
    };
    assert_ne!(migrated, first, "the fixture has a lineage");
    fails(oxid_stdin(
        &dir,
        &state,
        &["sync", "-"],
        &[],
        Some(&migrated),
    ));
    ok(oxid_stdin(
        &dir,
        &state,
        &["sync", "-", "-adopt-lineage"],
        &[],
        Some(&migrated),
    ));
    let runs = ok(oxid(
        &dir,
        &state,
        &[
            "query",
            "SELECT provenance_json FROM runs WHERE operation = 'sync' AND status = 'succeeded'",
            "-f",
            "json",
        ],
        &[],
    ));
    assert!(
        runs.contains("\"adopt_lineage\": true"),
        "recorded:\n{runs}"
    );
}
