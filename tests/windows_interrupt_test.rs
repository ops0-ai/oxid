//! Ctrl-Break on Windows before a run holds its locks (design 0009, 9.3, #85): oxid closes the
//! ephemeral resource its provider configuration read and exits 130, as on Unix
//! (`ephemeral_resource_test.rs`, `interrupt_at_the_prompt_closes`). Before 0.11.3 the console
//! event ended the process with nothing closed. The event reaches only the process group it
//! names: oxid is started in a group of its own, and its providers run in groups of their own
//! (`os_process::spawn_in_group`), so what is closed is closed by oxid. Uses hashicorp/random
//! 3.7.2 and hashicorp/tls 4.1.0, as the Unix test does.

#![cfg(windows)]

#[path = "support/plan_modes.rs"]
mod support;

use std::io::Read;
use std::os::windows::process::CommandExt;

use support::{Db, Project};

const CONFIG: &str = r#"
terraform {
  required_providers {
    random = { source = "hashicorp/random", version = "3.7.2" }
    tls    = { source = "hashicorp/tls", version = "4.1.0" }
  }
}
ephemeral "random_password" "p" {
  length  = 24
  special = false
}
provider "tls" {
  proxy {
    url      = "http://proxy.invalid:3128"
    password = ephemeral.random_password.p.result
  }
}
resource "terraform_data" "x" {}
"#;

/// `CREATE_NEW_PROCESS_GROUP`: the group a console event can name, which Ctrl-C does not reach.
const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;

#[test]
fn ctrl_break_at_the_prompt_closes_and_exits_130() {
    let p = Project::new(&Db::Sqlite, CONFIG);
    let mut child = p
        .cmd(&["apply"])
        .creation_flags(CREATE_NEW_PROCESS_GROUP)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    // Kept open until oxid exits, so the prompt does not read an end of input.
    let stdin = child.stdin.take();
    let mut stdout = child.stdout.take().unwrap();
    let seen = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
    let reader = {
        let seen = std::sync::Arc::clone(&seen);
        std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            while let Ok(n) = stdout.read(&mut buf) {
                if n == 0 {
                    break;
                }
                seen.lock()
                    .unwrap()
                    .push_str(&String::from_utf8_lossy(&buf[..n]));
            }
        })
    };
    let start = std::time::Instant::now();
    while !seen.lock().unwrap().contains("Enter a value:") {
        assert!(start.elapsed().as_secs() < 180, "{}", seen.lock().unwrap());
        assert!(
            child.try_wait().unwrap().is_none(),
            "{}",
            seen.lock().unwrap()
        );
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    // SAFETY: a console event to the process group of our own child (its id is the group's).
    let sent = unsafe {
        windows_sys::Win32::System::Console::GenerateConsoleCtrlEvent(
            windows_sys::Win32::System::Console::CTRL_BREAK_EVENT,
            child.id(),
        )
    };
    assert_ne!(sent, 0, "{}", std::io::Error::last_os_error());
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        assert!(start.elapsed().as_secs() < 300, "still running");
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    drop(stdin);
    reader.join().unwrap();
    let t = seen.lock().unwrap().clone();
    assert_eq!(status.code(), Some(130), "{t}");
    let address = "ephemeral.random_password.p";
    let opened = t.matches(&format!("{address}: Open complete")).count();
    let closed = t.matches(&format!("{address}: Close complete")).count();
    assert!(closed >= 1 && closed == opened, "{t}");
}
