//! Windows support (design 0008, section 7): providers reached over go-plugin's AutoMTLS (on
//! every platform here, through the debug switch `OXID_TEST_AUTOMTLS`), and on Windows the
//! `cmd /C` default of `local-exec`, owner-only state files and the home directory of the
//! path functions. Uses the real hashicorp/null provider (downloaded on first use).

#[allow(dead_code)]
mod common;
#[path = "common/project.rs"]
mod project;

use project::{ok, Db, Project};

const NULL: &str = r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "3.2.4" }
  }
}
resource "null_resource" "a" {}
"#;

/// With AutoMTLS asked for, oxid sends its certificate, the provider answers with its own in
/// the handshake, and every call goes over mutual TLS (before, oxid never asked, so a
/// Windows provider was called in plaintext on a loopback port any local user can reach).
#[test]
fn providers_are_called_over_mutual_tls() {
    let p = Project::new(&Db::Sqlite, NULL);
    ok(p.run(&["init"], &[]));
    let env = [("OXID_TEST_AUTOMTLS", "1"), ("TF_LOG", "info")];
    let out = ok(p.run(&["apply", "--auto-approve"], &env));
    assert!(out.contains("(mutual TLS)"), "{out}");
    assert!(out.contains("1 added"), "{out}");
    let out = ok(p.run(&["plan"], &env));
    assert!(out.contains("No changes"), "{out}");
}

/// `local-exec` without `interpreter` runs `cmd /C` on Windows, as OpenTofu does (before,
/// `/bin/sh`, which does not exist there).
#[cfg(windows)]
#[test]
fn local_exec_runs_cmd_by_default() {
    let p = Project::new(
        &Db::Sqlite,
        r#"
resource "terraform_data" "a" {
  provisioner "local-exec" {
    command = "echo os=%OS%"
  }
}
"#,
    );
    ok(p.run(&["init"], &[]));
    let out = ok(p.run(&["apply", "--auto-approve"], &[]));
    assert!(out.contains("os=Windows_NT"), "{out}");
}

/// The working directory and the state database get a DACL of their own (owner and SYSTEM),
/// not the permissions inherited from the parent directory (marked `(I)` by icacls).
#[cfg(windows)]
#[test]
fn state_files_are_owner_only() {
    let p = Project::new(&Db::Sqlite, "");
    ok(p.run(&["init"], &[]));
    ok(p.run(&["apply", "--auto-approve"], &[]));
    // -wal and -shm exist while the database is open (SQLite deletes them when it closes it):
    // oxid creates them owner-only before each open.
    let db = p.join(".oxid\\oxid.db");
    let _open = oxid::state::sqlite::SqliteBackend::open(db.to_str().unwrap()).unwrap();
    for path in [
        ".oxid",
        ".oxid\\oxid.db",
        ".oxid\\oxid.db-wal",
        ".oxid\\oxid.db-shm",
    ] {
        let o = std::process::Command::new("icacls")
            .arg(p.join(path))
            .output()
            .unwrap();
        let acl = String::from_utf8_lossy(&o.stdout);
        assert!(o.status.success(), "{acl}");
        assert!(!acl.contains("(I)"), "{path}: {acl}");
        for other in ["Everyone", "BUILTIN\\Users", "Authenticated Users"] {
            assert!(!acl.contains(other), "{path}: {acl}");
        }
    }
}

/// `pathexpand` takes the home directory from `USERPROFILE` when `HOME` is unset, and
/// returns a Windows path (Go's `filepath.Join`); `abspath` a `/`-separated one.
#[cfg(windows)]
#[test]
fn path_functions_use_windows_paths() {
    use oxid::cty::Value as V;
    use oxid::executor::functions::{call, FnEnv};
    std::env::remove_var("HOME");
    std::env::set_var("USERPROFILE", r"C:\Users\someone");
    let v = call("pathexpand", &[V::string("~/a/b")], &FnEnv::default()).unwrap();
    assert_eq!(v, V::string(r"C:\Users\someone\a\b"));
    let v = call("abspath", &[V::string("a\\b")], &FnEnv::default()).unwrap();
    let cwd = std::env::current_dir().unwrap();
    let want = format!("{}/a/b", cwd.display()).replace('\\', "/");
    assert_eq!(v, V::string(&want));
    // Go's filepath.Base and filepath.Dir on Windows: drive roots and UNC shares.
    for (f, arg, want) in [
        ("basename", r"C:\x\y.txt", "y.txt"),
        ("basename", r"C:\", r"\"),
        ("basename", "C:", r"\"),
        ("basename", r"\\host\share", r"\"),
        ("basename", r"\\host\share\x", "x"),
        ("basename", "a/b/", "b"),
        ("dirname", r"C:\x", r"C:\"),
        ("dirname", r"C:\x\y", r"C:\x"),
        ("dirname", "C:x", "C:."),
        ("dirname", r"\\host\share\x", r"\\host\share\"),
        ("dirname", r"\\host\share", r"\\host\share"),
        ("dirname", "a/b/c", r"a\b"),
        ("dirname", "x", "."),
    ] {
        let v = call(f, &[V::string(arg)], &FnEnv::default()).unwrap();
        assert_eq!(v, V::string(want), "{f}({arg:?})");
    }
}

/// On Windows a dead lock holder is never taken over early (no boot identifier tells two
/// machines with the same NetBIOS name apart): its locks wait for their lease.
#[cfg(windows)]
#[test]
fn dead_holders_wait_for_their_lease() {
    use oxid::state::lock::{holder_is_dead_here, process_holder};
    let mut child = std::process::Command::new("cmd")
        .args(["/C", "exit"])
        .spawn()
        .unwrap();
    let pid = child.id();
    child.wait().unwrap();
    let ours = process_holder();
    let holder = ours.replace(
        &format!("pid={}", std::process::id()),
        &format!("pid={pid}"),
    );
    assert_ne!(holder, ours);
    assert!(!holder_is_dead_here(&holder), "{holder}");
    // Stable within the process.
    assert_eq!(process_holder(), ours);
}
