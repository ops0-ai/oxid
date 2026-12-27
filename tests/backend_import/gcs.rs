//! The gcs reader against a local stub (design 0008, 5.2.2): the
//! `<prefix>/<workspace>.tfstate` layout through `storage_custom_endpoint`, a bearer token
//! from `access_token`, 403 refused.

use crate::harness::*;

#[test]
fn gcs_prefix_layout_and_token() {
    let root = tempfile::tempdir().unwrap();
    let (default, stage) = (
        tfstate(root.path(), &["a"], "default"),
        tfstate(root.path(), &["a"], "stage"),
    );
    let default = std::sync::Arc::new(std::sync::Mutex::new(default));
    let served = std::sync::Arc::clone(&default);
    let stub = Stub::start(move |r| {
        if r.header("authorization") != Some("Bearer gtok") {
            return (403, "application/json", "{}".into());
        }
        match r.path.as_str() {
            "/storage/v1/b/bkt/o/envs%2Fapp%2Fdefault.tfstate?alt=media" => {
                (200, "application/json", served.lock().unwrap().clone())
            }
            "/storage/v1/b/bkt/o/envs%2Fapp%2Fstage.tfstate?alt=media" => {
                (200, "application/json", stage.clone())
            }
            _ => (404, "application/json", "{}".into()),
        }
    });
    let backend = |token: &str| {
        format!(
            "terraform {{\n  backend \"gcs\" {{\n    bucket = \"bkt\"\n    prefix = \"envs/app\"\n    access_token = \"{token}\"\n    storage_custom_endpoint = \"{}/storage/v1/\"\n  }}\n}}\n{}",
            stub.url(),
            config(&["a"])
        )
    };
    let (dir, state) = project(root.path(), "app", &backend("gtok"));
    let t = ok(oxid(&dir, &state, &["init"], &[]));
    assert!(t.contains("gs://bkt/envs/app/default.tfstate"), "{t}");
    mirror_flow(&dir, &state, &[], || {
        let mut d = default.lock().unwrap();
        *d = bumped(&d);
    });
    no_changes(&dir, &state, &[]);
    let stage_env = [("TF_WORKSPACE", "stage")];
    let t = ok(oxid(&dir, &state, &["init"], &stage_env));
    assert!(t.contains("envs/app/stage.tfstate"), "{t}");
    no_changes(&dir, &state, &stage_env);
    // A token without access: refused, nothing created.
    let (dir2, state2) = project(root.path(), "app2", &backend("other"));
    let t = fails(oxid(&dir2, &state2, &["init"], &[]));
    assert!(t.contains("403"), "{t}");
    assert!(!state2.join("oxid.db").exists());
}
