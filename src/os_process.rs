//! Child processes oxid can kill with everything they started (design 0008, 7.2 and 7.4): a
//! provider or a `local-exec` command in its own process group on unix. Track W adds Windows.

/// Start `cmd` in its own process group (unix), for [`kill_group`].
pub fn spawn_in_group(cmd: &mut tokio::process::Command) -> std::io::Result<tokio::process::Child> {
    #[cfg(unix)]
    cmd.process_group(0);
    cmd.spawn()
}

/// Kill the process group that the child `pid` of [`spawn_in_group`] leads (unix only).
pub fn kill_group(pid: u32) {
    #[cfg(unix)]
    // SAFETY: kill(2) on the process group of a child spawned in its own group and not reaped
    // yet (callers stop tracking a pid before it is reaped); it leads the group.
    unsafe {
        libc::kill(-(pid as libc::pid_t), libc::SIGKILL);
    }
    #[cfg(not(unix))]
    let _ = pid;
}

/// `local-exec`'s interpreter when it names none: the program and its first argument.
pub fn default_shell() -> Vec<String> {
    vec!["/bin/sh".to_string(), "-c".to_string()]
}
