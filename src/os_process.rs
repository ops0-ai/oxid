//! Child processes oxid can kill with everything they started (design 0008, 7.2 and 7.4): a
//! provider or a `local-exec` command in its own process group on unix, in its own Job Object
//! on Windows. Also where stdout points.

/// Start `cmd` in its own process group (unix) or Job Object (Windows), for [`kill_group`].
pub fn spawn_in_group(cmd: &mut tokio::process::Command) -> std::io::Result<tokio::process::Child> {
    #[cfg(unix)]
    cmd.process_group(0);
    // Like a unix process group: the console's Ctrl-C reaches oxid only, which stops the
    // child itself.
    #[cfg(windows)]
    cmd.creation_flags(windows_sys::Win32::System::Threading::CREATE_NEW_PROCESS_GROUP);
    let child = cmd.spawn()?;
    #[cfg(windows)]
    jobs::assign(&child);
    Ok(child)
}

/// Kill the process group (unix) or Job Object (Windows) of the child `pid` of
/// [`spawn_in_group`].
pub fn kill_group(pid: u32) {
    #[cfg(unix)]
    // SAFETY: kill(2) on the process group of a child spawned in its own group and not reaped
    // yet (callers stop tracking a pid before it is reaped); it leads the group.
    unsafe {
        libc::kill(-(pid as libc::pid_t), libc::SIGKILL);
    }
    #[cfg(windows)]
    jobs::terminate(pid);
}

/// Windows: kill the child `pid` of [`spawn_in_group`], and what it started, when oxid exits
/// however it ends (the unix provider watchdog's job): its Job Object is killed when oxid's
/// handle to it closes.
#[cfg(windows)]
pub fn kill_with_oxid(pid: u32) {
    jobs::kill_on_close(pid);
}

/// Windows: the child `pid` of [`spawn_in_group`] has exited: close its Job Object, unless
/// [`kill_with_oxid`] set it (what a `local-exec` command left running keeps running, as on
/// unix; a provider's job is closed by [`kill_group`] or when oxid exits).
#[cfg(windows)]
pub fn release(pid: u32) {
    jobs::release(pid);
}

/// `local-exec`'s interpreter when it names none: the program and its first argument
/// (OpenTofu's defaults).
pub fn default_shell() -> Vec<String> {
    match cfg!(windows) {
        true => vec!["cmd".to_string(), "/C".to_string()],
        false => vec!["/bin/sh".to_string(), "-c".to_string()],
    }
}

/// Point stdout (descriptor 1, or the Windows standard output handle, which child processes
/// inherit too) at stderr, or at the null device when `to_null`. Returns the previous stdout,
/// to write to or to give back to [`restore_stdout`]. A failed flush or open is returned as
/// it is, a failed redirect as "cannot redirect stdout: ...".
pub fn redirect_stdout(to_null: bool) -> std::io::Result<std::fs::File> {
    use std::io::Write;
    std::io::stdout().flush()?;
    let null = to_null
        .then(|| {
            let name = if cfg!(windows) { "NUL" } else { "/dev/null" };
            std::fs::OpenOptions::new().write(true).open(name)
        })
        .transpose()?;
    #[cfg(unix)]
    {
        use std::os::fd::{AsRawFd, FromRawFd};
        let target = null.as_ref().map_or(2, |f| f.as_raw_fd());
        // SAFETY: dup/dup2 on the process's own standard descriptors; `saved` is a new
        // descriptor owned by the File returned.
        let saved = unsafe { libc::dup(1) };
        if saved < 0 || unsafe { libc::dup2(target, 1) } < 0 {
            return Err(redirect_failed());
        }
        Ok(unsafe { std::fs::File::from_raw_fd(saved) })
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::{FromRawHandle, IntoRawHandle};
        use windows_sys::Win32::System::Console::{
            GetStdHandle, SetStdHandle, STD_ERROR_HANDLE, STD_OUTPUT_HANDLE,
        };
        // SAFETY: reads and sets this process's standard handles. The null device's handle
        // stays open as stdout; the saved one is owned by the File returned.
        unsafe {
            let saved = GetStdHandle(STD_OUTPUT_HANDLE);
            if saved.is_null() || saved == windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE {
                return Err(std::io::Error::other(
                    "cannot redirect stdout: there is no standard output",
                ));
            }
            let target = match null {
                Some(f) => f.into_raw_handle(),
                None => GetStdHandle(STD_ERROR_HANDLE),
            };
            if SetStdHandle(STD_OUTPUT_HANDLE, target) == 0 {
                return Err(redirect_failed());
            }
            Ok(std::fs::File::from_raw_handle(saved))
        }
    }
}

fn redirect_failed() -> std::io::Error {
    let e = std::io::Error::last_os_error();
    std::io::Error::new(e.kind(), format!("cannot redirect stdout: {e}"))
}

/// Make `saved`, from [`redirect_stdout`], stdout again.
pub fn restore_stdout(saved: std::fs::File) {
    use std::io::Write;
    let _ = std::io::stdout().flush();
    #[cfg(unix)]
    // SAFETY: restores the descriptor saved by `redirect_stdout`; `saved` closes after.
    unsafe {
        libc::dup2(std::os::fd::AsRawFd::as_raw_fd(&saved), 1);
    }
    #[cfg(windows)]
    // SAFETY: the handle saved by `redirect_stdout` becomes stdout again and stays open.
    unsafe {
        let handle = std::os::windows::io::IntoRawHandle::into_raw_handle(saved);
        windows_sys::Win32::System::Console::SetStdHandle(
            windows_sys::Win32::System::Console::STD_OUTPUT_HANDLE,
            handle,
        );
    }
}

/// One Job Object per child of [`spawn_in_group`], by pid.
#[cfg(windows)]
mod jobs {
    use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JobObjectExtendedLimitInformation,
        SetInformationJobObject, TerminateJobObject, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
        JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    };

    /// Each child's pid, job handle, and whether the job is killed when oxid exits.
    static JOBS: std::sync::Mutex<Vec<(u32, usize, bool)>> = std::sync::Mutex::new(Vec::new());

    fn jobs() -> std::sync::MutexGuard<'static, Vec<(u32, usize, bool)>> {
        JOBS.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Put `child` in a new Job Object. Without one (warned), [`terminate`] kills the child
    /// alone.
    // shortcut: what the child starts before it is assigned (microseconds after the start)
    // stays outside the job; starting it suspended needs its main thread's handle, which
    // std does not give.
    pub fn assign(child: &tokio::process::Child) {
        let (Some(pid), Some(process)) = (child.id(), child.raw_handle()) else {
            return;
        };
        // SAFETY: a new unnamed job, and the handle of a running child we own.
        unsafe {
            let job = CreateJobObjectW(std::ptr::null(), std::ptr::null());
            if job.is_null() || AssignProcessToJobObject(job, process as HANDLE) == 0 {
                tracing::warn!(
                    "No Job Object for process {pid} (what it starts may outlive it): {}",
                    std::io::Error::last_os_error()
                );
                if !job.is_null() {
                    CloseHandle(job);
                }
                return;
            }
            let mut jobs = jobs();
            // An earlier child that had this pid has exited.
            if let Some(i) = jobs.iter().position(|(p, ..)| *p == pid) {
                CloseHandle(jobs.swap_remove(i).1 as HANDLE);
            }
            jobs.push((pid, job as usize, false));
        }
    }

    pub fn terminate(pid: u32) {
        let job = {
            let mut jobs = jobs();
            jobs.iter()
                .position(|(p, ..)| *p == pid)
                .map(|i| jobs.swap_remove(i).1)
        };
        let Some(job) = job else {
            // SAFETY: opens, terminates and closes the process `pid`, a child not reaped yet.
            unsafe {
                use windows_sys::Win32::System::Threading::{
                    OpenProcess, TerminateProcess, PROCESS_TERMINATE,
                };
                let process = OpenProcess(PROCESS_TERMINATE, 0, pid);
                if !process.is_null() {
                    TerminateProcess(process, 1);
                    CloseHandle(process);
                }
            }
            return;
        };
        // SAFETY: a job handle created in `assign`, removed from the list so closed once.
        unsafe {
            TerminateJobObject(job as HANDLE, 1);
            CloseHandle(job as HANDLE);
        }
    }

    pub fn kill_on_close(pid: u32) {
        let mut jobs = jobs();
        let Some(entry) = jobs.iter_mut().find(|(p, ..)| *p == pid) else {
            return;
        };
        entry.2 = true;
        let job = entry.1;
        // SAFETY: a zeroed limit structure (valid: no limits) with one flag set, on a job
        // handle created in `assign`.
        unsafe {
            let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = std::mem::zeroed();
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            SetInformationJobObject(
                job as HANDLE,
                JobObjectExtendedLimitInformation,
                (&info as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
                std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            );
        }
    }

    pub fn release(pid: u32) {
        let mut jobs = jobs();
        if let Some(i) = jobs.iter().position(|(p, _, kill)| *p == pid && !kill) {
            // SAFETY: a job handle created in `assign`, removed from the list so closed once.
            unsafe { CloseHandle(jobs.swap_remove(i).1 as HANDLE) };
        }
    }
}
