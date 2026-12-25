//! The local reader's workspace layout, the workspace rule and one workspace,
//! one state (A5), on SQLite.

use crate::harness::*;

/// A project whose tofu workspaces `default` and `stage` each have state, in OpenTofu's local
/// layout (`path` for default, `terraform.tfstate.d/stage/terraform.tfstate`).
fn two_workspaces(root: &std::path::Path) -> (std::path::PathBuf, std::path::PathBuf) {
    let tf = format!(
        "terraform {{\n  backend \"local\" {{\n    path = \"state/prod.tfstate\"\n  }}\n}}\n{}",
        config(&["a", "b"])
    );
    let (dir, state) = project(root, "app", &tf);
    std::fs::create_dir_all(dir.join("state")).unwrap();
    std::fs::write(
        dir.join("state/prod.tfstate"),
        tfstate(root, &["a", "b"], "default"),
    )
    .unwrap();
    std::fs::create_dir_all(dir.join("terraform.tfstate.d/stage")).unwrap();
    std::fs::write(
        dir.join("terraform.tfstate.d/stage/terraform.tfstate"),
        tfstate(root, &["a", "b"], "stage"),
    )
    .unwrap();
    (dir, state)
}

#[test]
fn named_workspaces_import_their_own_state() {
    let root = tempfile::tempdir().unwrap();
    let (dir, state) = two_workspaces(root.path());
    // default: imported from `path`, and init names the other workspace.
    let t = ok(oxid(&dir, &state, &["init"], &[]));
    assert!(t.contains("state/prod.tfstate"), "{t}");
    assert!(t.contains("TF_WORKSPACE=stage oxid init"), "{t}");
    no_changes(&dir, &state, &[]);
    // stage: its own file, into oxid workspace `stage`; its plan has no changes.
    let stage = [("TF_WORKSPACE", "stage")];
    // The path as the platform writes it (`\` on Windows, as OpenTofu there).
    let t = ok(oxid(&dir, &state, &["init"], &stage)).replace('\\', "/");
    assert!(
        t.contains("terraform.tfstate.d/stage/terraform.tfstate"),
        "{t}"
    );
    no_changes(&dir, &state, &stage);
    // A tofu workspace that has no state: created, said, default untouched.
    let t = ok(oxid(&dir, &state, &["init"], &[("TF_WORKSPACE", "qa")]));
    assert!(
        t.contains("No Terraform state at") && t.contains("qa"),
        "{t}"
    );
    assert_eq!(addresses(&dir, &state, &[]).len(), 2);
}

#[test]
fn import_tfstate_without_a_path_reads_the_matching_workspace() {
    let root = tempfile::tempdir().unwrap();
    let (dir, state) = two_workspaces(root.path());
    ok(oxid(&dir, &state, &["workspace", "new", "stage"], &[]));
    let env = [("OXID_WORKSPACE", "stage")];
    let t = ok(oxid(&dir, &state, &["import", "tfstate"], &env)).replace('\\', "/");
    assert!(
        t.contains("terraform.tfstate.d/stage/terraform.tfstate"),
        "names the source it read:\n{t}"
    );
    // terraform.workspace in the imported state is "stage": no changes.
    no_changes(&dir, &state, &env);
}

#[test]
fn renamed_workspace_keeps_terraform_workspace() {
    let root = tempfile::tempdir().unwrap();
    let (dir, state) = two_workspaces(root.path());
    let env = [("TF_WORKSPACE", "stage"), ("OXID_WORKSPACE", "net-stage")];
    ok(oxid(&dir, &state, &["init"], &env));
    // `terraform.workspace` evaluates to "stage", the Terraform workspace imported.
    no_changes(&dir, &state, &[("OXID_WORKSPACE", "net-stage")]);
    // A second init imports nothing.
    let t = ok(oxid(&dir, &state, &["init"], &env));
    assert!(!t.contains("Imported"), "{t}");
}

#[test]
fn tofu_selected_workspace_is_not_guessed() {
    let root = tempfile::tempdir().unwrap();
    let (dir, state) = two_workspaces(root.path());
    std::fs::create_dir_all(dir.join(".terraform")).unwrap();
    std::fs::write(dir.join(".terraform/environment"), "stage").unwrap();
    let t = fails(oxid(&dir, &state, &["init"], &[]));
    assert!(t.contains("TF_WORKSPACE=stage oxid init"), "{t}");
    assert!(!state.join("oxid.db").exists(), "nothing created");
}

#[test]
fn one_workspace_holds_one_state() {
    let root = tempfile::tempdir().unwrap();
    let shared = root.path().join("shared");
    let (a, _) = project(root.path(), "a", &config(&["a1"]));
    let (b, _) = project(root.path(), "b", &config(&["b1"]));
    std::fs::write(
        a.join("terraform.tfstate"),
        tfstate(root.path(), &["a1"], "default"),
    )
    .unwrap();
    std::fs::write(
        b.join("terraform.tfstate"),
        tfstate(root.path(), &["b1"], "default"),
    )
    .unwrap();
    ok(oxid(&a, &shared, &["init"], &[]));
    // b's state is another one: refused, naming the workspace and the fix; nothing changed.
    let o = oxid(&b, &shared, &["init", "--json"], &[]);
    let t = fails(o.clone());
    let doc: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["error"]["code"], "state_mismatch");
    assert_eq!(doc["error"]["details"]["workspace"], "default");
    assert_eq!(addresses(&a, &shared, &[]), ["terraform_data.a1"]);
    assert!(
        t.contains("TF_WORKSPACE=default OXID_WORKSPACE=<name> oxid init"),
        "{t}"
    );
    // Into its own workspace: imported, and both plans are clean.
    let env = [("TF_WORKSPACE", "default"), ("OXID_WORKSPACE", "b")];
    let t = ok(oxid(&b, &shared, &["init"], &env));
    assert!(t.contains("Imported 1"), "{t}");
    no_changes(&a, &shared, &[]);
    no_changes(&b, &shared, &env);
    // The same state again into a third workspace: its lineage is b's.
    let c = [("TF_WORKSPACE", "default"), ("OXID_WORKSPACE", "c")];
    let t = fails(oxid(&b, &shared, &["init"], &c));
    assert!(t.contains("already imported as workspace \"b\""), "{t}");
}

/// A mirror of a state oxid reads itself (the local backend's file) is kept current by `oxid
/// sync`, as the refusal of a write to it says; no pipe.
#[test]
fn mirror_of_a_readable_backend_names_oxid_sync() {
    let root = tempfile::tempdir().unwrap();
    let (dir, state) = two_workspaces(root.path());
    let net = [("OXID_WORKSPACE", "net")];
    let env = [("TF_WORKSPACE", "stage"), ("OXID_WORKSPACE", "net")];
    ok(oxid(&dir, &state, &["sync"], &env));
    let t = fails(oxid(
        &dir,
        &state,
        &["state", "rm", "terraform_data.a"],
        &net,
    ));
    assert!(t.contains("mirrors"), "{t}");
    let again = "`oxid sync ./terraform.tfstate.d/stage/terraform.tfstate` reads it again";
    assert!(t.replace('\\', "/").contains(again), "{t}");
    assert!(!t.contains("state pull"), "{t}");
}
