use super::error::StateError;
use super::models::WORKSPACE_LOCK_ADDRESS;
use anyhow::Result;

/// Sort and de-duplicate lock addresses (fixed order avoids lock-order surprises).
pub(crate) fn normalize_lock_addresses(addresses: &[String]) -> Vec<String> {
    let mut v = addresses.to_vec();
    v.sort();
    v.dedup();
    v
}

/// Given the unexpired locks of a workspace as (address, holder, acquired_at),
/// return the first one that conflicts with `wanted` (sorted). The workspace lock
/// conflicts with everything.
pub(crate) fn find_lock_conflict(
    existing: &[(String, String, String)],
    wanted: &[String],
) -> Option<StateError> {
    let wants_ws = wanted.iter().any(|a| a == WORKSPACE_LOCK_ADDRESS);
    existing
        .iter()
        .find(|(addr, _, _)| {
            wants_ws || addr == WORKSPACE_LOCK_ADDRESS || wanted.binary_search(addr).is_ok()
        })
        .map(|(address, holder, acquired_at)| StateError::LockHeld {
            address: address.clone(),
            holder: holder.clone(),
            acquired_at: acquired_at.clone(),
        })
}

/// Expiry for a lock taken at `now`. `None`, `Some(0)` and out-of-range TTLs
/// mean "no expiry" (never wrap into an already-expired lock).
pub(crate) fn lock_expiry(
    now: chrono::DateTime<chrono::Utc>,
    ttl_secs: Option<u64>,
) -> Option<chrono::DateTime<chrono::Utc>> {
    let secs = i64::try_from(ttl_secs.filter(|t| *t > 0)?).ok()?;
    now.checked_add_signed(chrono::Duration::try_seconds(secs)?)
}

/// How long a run lock survives a crashed oxid on another host before another run may
/// reclaim it. On the same host a dead holder is reclaimed once it missed a renewal: none of
/// its locks renewed within three tenths of this (180 s), or, holding none, its running run
/// older than this (see [`holder_reapable`]); a cloned machine's live run, which shares the
/// host id, renews and so is never taken over. A live run renews its locks every quarter of
/// this, so it loses them only after failing to reach the state for 7.5 minutes (or a machine
/// sleep), and then stops by itself (`StateError::LocksLost`).
pub const RUN_LOCK_TTL_SECS: u64 = 10 * 60;

/// [`RUN_LOCK_TTL_SECS`], or in debug builds `OXID_TEST_LOCK_TTL_SECS` (the regression tests'
/// way to see leases expire and renew within seconds).
pub fn run_lock_ttl_secs() -> u64 {
    #[cfg(debug_assertions)]
    if let Some(ttl) = std::env::var("OXID_TEST_LOCK_TTL_SECS")
        .ok()
        .and_then(|t| t.parse().ok())
    {
        return ttl;
    }
    RUN_LOCK_TTL_SECS
}

/// This process as a lock holder and run owner:
/// `<user>@<hostname> pid=<pid> host=<host id> id=<random>[ agent=<OXID_AGENT_ID>]`. The host
/// id tells machines (and PID namespaces) that share a hostname apart; the random id tells
/// this process from an earlier one that had the same PID.
pub fn process_holder() -> &'static str {
    static HOLDER: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    HOLDER.get_or_init(|| {
        // Sanitized as provenance is (design 0006, 4.4): a secret-shaped value is not stored.
        let user = std::env::var("USER")
            .or_else(|_| std::env::var("USERNAME"))
            .ok()
            .and_then(|u| crate::provenance::sanitize(&u, 256))
            .unwrap_or_else(|| "unknown".into());
        let agent = agent_id()
            .map(|a| format!(" agent={a}"))
            .unwrap_or_default();
        let id = &uuid::Uuid::new_v4().simple().to_string()[..8];
        format!(
            "{user}@{} pid={} host={} id={id}{agent}",
            hostname(),
            std::process::id(),
            host_id()
        )
    })
}

/// The agent running this process, from `OXID_AGENT_ID` when it is set and not empty, and
/// passes the provenance sanitizer (design 0006, 4.4): recorded in `runs.agent_id` and in the
/// lock holder.
pub fn agent_id() -> Option<&'static str> {
    static ID: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    ID.get_or_init(|| {
        std::env::var("OXID_AGENT_ID")
            .ok()
            .and_then(|a| crate::provenance::sanitize(&a, 256))
    })
    .as_deref()
}

pub(crate) fn hostname() -> String {
    #[cfg(unix)]
    {
        let mut buf = [0u8; 256];
        // SAFETY: the buffer outlives the call and its length is passed.
        if unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) } == 0 {
            let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
            return String::from_utf8_lossy(&buf[..end]).into_owned();
        }
    }
    std::env::var("COMPUTERNAME").unwrap_or_else(|_| "unknown".into())
}

/// This machine's boot (and, on Linux, PID namespace) with its hostname, hashed: processes
/// see each other's PIDs only when it is the same.
fn host_id() -> &'static str {
    static ID: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    ID.get_or_init(|| {
        use sha2::{Digest, Sha256};
        // Any part unreadable (restricted containers): unknown.
        #[cfg(target_os = "linux")]
        let boot = match (
            std::fs::read_to_string("/proc/sys/kernel/random/boot_id"),
            std::fs::read_link("/proc/self/ns/pid"),
        ) {
            (Ok(boot), Ok(ns)) if !boot.trim().is_empty() => format!("{boot}{ns:?}"),
            _ => String::new(),
        };
        #[cfg(target_os = "macos")]
        let boot = {
            let mut tv = libc::timeval {
                tv_sec: 0,
                tv_usec: 0,
            };
            let mut len = std::mem::size_of::<libc::timeval>();
            let mut mib = [libc::CTL_KERN, libc::KERN_BOOTTIME];
            // SAFETY: `tv` and `len` describe a valid output buffer for KERN_BOOTTIME.
            let rc = unsafe {
                libc::sysctl(
                    mib.as_mut_ptr(),
                    2,
                    (&mut tv as *mut libc::timeval).cast(),
                    &mut len,
                    std::ptr::null_mut(),
                    0,
                )
            };
            if rc == 0 {
                format!("{}.{}", tv.tv_sec, tv.tv_usec)
            } else {
                String::new()
            }
        };
        // Windows: no boot identifier as reliable as Linux's and macOS's (COMPUTERNAME is a
        // truncated NetBIOS name, and two machines boot in the same second), so a dead
        // holder's locks wait for their lease there.
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let boot = String::new();
        if boot.is_empty() {
            // Unknown: matches no other process, so no lock is ever taken over early.
            return uuid::Uuid::new_v4().simple().to_string()[..12].to_string();
        }
        // macOS: the machine's persistent UUID (`kern.uuid`) in place of the hostname, which
        // changes with the network (DHCP) and would make a crashed run's holder look like
        // another host's, leaving its locks to their lease. The boot time stays in the hash: a
        // pid from before a reboot names no process now. A holder written by 0.11.3 (hashed
        // with the hostname) looks like another host's to this: its locks wait for their lease
        // instead of being taken over early, which is safe.
        #[cfg(target_os = "macos")]
        if let Some(machine) = machine_uuid() {
            return hex::encode(&Sha256::digest(format!("{machine}\0{boot}"))[..6]);
        }
        hex::encode(&Sha256::digest(format!("{}\0{boot}", hostname()))[..6])
    })
}

/// `kern.uuid`: the machine's persistent UUID (none when it cannot be read: the hostname is
/// used, as before).
#[cfg(target_os = "macos")]
fn machine_uuid() -> Option<String> {
    let name = std::ffi::CString::new("kern.uuid").ok()?;
    let mut buf = [0u8; 64];
    let mut len = buf.len();
    // SAFETY: `buf` and `len` describe a valid output buffer; the name is NUL-terminated.
    let rc = unsafe {
        libc::sysctlbyname(
            name.as_ptr(),
            buf.as_mut_ptr().cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    let text = std::str::from_utf8(buf.get(..len)?).ok()?;
    let text = text.trim_end_matches('\0').trim();
    (rc == 0 && !text.is_empty()).then(|| text.to_string())
}

/// Whether `holder` (see [`process_holder`]) is a process of this host and boot that no
/// longer exists. Its locks are taken over once it also missed a renewal
/// ([`holder_reapable`]). Holders on other hosts, written by older oxid versions, or alive
/// are never dead.
pub fn holder_is_dead_here(holder: &str) -> bool {
    let field = |key: &str| {
        holder
            .split_whitespace()
            .find_map(|t| t.strip_prefix(key)?.strip_prefix('='))
    };
    let (Some(pid), Some(host)) = (field("pid"), field("host")) else {
        return false;
    };
    let Ok(pid) = pid.parse::<i32>() else {
        return false;
    };
    if host != host_id() || pid <= 0 {
        return false;
    }
    if pid == std::process::id() as i32 {
        // This PID is ours now: an earlier process that had it (another id) is gone.
        return holder != process_holder() && field("id").is_some();
    }
    #[cfg(unix)]
    {
        // SAFETY: signal 0 only checks that the process exists.
        let failed = unsafe { libc::kill(pid, 0) } != 0;
        failed && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
    }
    #[cfg(not(unix))]
    false
}

/// Whether `holder`'s locks and running runs may be taken over now: it is a dead process of
/// this host ([`holder_is_dead_here`]) that missed a renewal (design 0009, 9.4). The backend
/// is asked only for a dead holder.
pub async fn holder_reapable(
    backend: &dyn super::backend::StateBackend,
    workspace_id: &str,
    holder: &str,
) -> Result<bool> {
    if !holder_is_dead_here(holder) {
        return Ok(false);
    }
    let ttl = run_lock_ttl_secs();
    Ok(!backend
        .holder_renewed_since(workspace_id, holder, ttl, ttl * 3 / 10)
        .await?)
}

/// A Go-style duration, as Terraform's `-lock-timeout=30s`: numbers (decimals allowed), each
/// with a unit `ns`, `us`, `ms`, `s`, `m` or `h`, such as `1m30s` or `1.5h`; `0` alone is zero.
pub fn parse_duration(s: &str) -> Result<std::time::Duration> {
    let invalid =
        || anyhow::anyhow!("invalid duration {s:?} (examples: 0s, 500ms, 30s, 5m, 1h30m)");
    if s == "0" {
        return Ok(std::time::Duration::ZERO);
    }
    let mut rest = s;
    let mut total = 0f64;
    if rest.is_empty() {
        return Err(invalid());
    }
    while !rest.is_empty() {
        let n = rest
            .find(|c: char| !c.is_ascii_digit() && c != '.')
            .ok_or_else(invalid)?;
        let value: f64 = rest[..n].parse().map_err(|_| invalid())?;
        rest = &rest[n..];
        let u = rest
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(rest.len());
        let unit = match &rest[..u] {
            "ns" => 1e-9,
            "us" | "µs" => 1e-6,
            "ms" => 1e-3,
            "s" => 1.0,
            "m" => 60.0,
            "h" => 3600.0,
            _ => return Err(invalid()),
        };
        total += value * unit;
        rest = &rest[u..];
    }
    std::time::Duration::try_from_secs_f64(total).map_err(|_| invalid())
}

/// The run was stopped with Ctrl-C, SIGTERM or SIGHUP (exit status 130).
#[derive(Debug, thiserror::Error)]
#[error("interrupted")]
pub struct Interrupted;

/// Set when the run must not start new resource operations (interrupt, lost locks).
static STOP: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Whether new resource operations must not start; the DAG walker checks it.
pub fn stop_requested() -> bool {
    STOP.load(std::sync::atomic::Ordering::SeqCst)
}

/// Set while [`hold`]'s heartbeat waits on a lock renewal; [`RENEWAL_DONE`] wakes on its end.
static RENEWING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
/// When the heartbeat's next renewal is due, while it runs and has not given up.
static RENEWAL_DUE: std::sync::Mutex<Option<tokio::time::Instant>> = std::sync::Mutex::new(None);
static RENEWAL_DONE: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// Returns once no lock renewal is due or in flight. The heartbeat runs on the work's task, so
/// a renewal only progresses while the work waits: a key change waits here between batches
/// (see `crypto::batch_done`), or a batch that blocks the thread could start before the
/// renewal got its answer (or before the timer that starts it fired), and the lease lapse.
pub async fn renewal_settled() {
    loop {
        let done = RENEWAL_DONE.notified();
        tokio::pin!(done);
        done.as_mut().enable();
        let due = *RENEWAL_DUE.lock().unwrap_or_else(|p| p.into_inner());
        let overdue = due.is_some_and(|d| tokio::time::Instant::now() >= d);
        if !overdue && !RENEWING.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        done.await;
    }
}

/// Record when the next renewal is due (`None`: none will be), waking [`renewal_settled`].
fn renewal_due(due: Option<tokio::time::Instant>) {
    *RENEWAL_DUE.lock().unwrap_or_else(|p| p.into_inner()) = due;
    RENEWAL_DONE.notify_waiters();
}

/// Woken on a run's first interrupt.
static INTERRUPT: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// Set with [`INTERRUPT`], for waiters that were not yet waiting.
static INTERRUPTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Whether this run's providers were asked to stop (an interrupt, or lost locks).
pub fn stop_sent() -> bool {
    INTERRUPTED.load(std::sync::atomic::Ordering::SeqCst)
}

/// Returns on the first Ctrl-C, SIGTERM or SIGHUP of a run, or when its locks are lost
/// (providers then get Stop), or at once if that already happened.
pub async fn interrupted() {
    let notified = INTERRUPT.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    if !INTERRUPTED.load(std::sync::atomic::Ordering::SeqCst) {
        notified.await;
    }
}

/// Set as an interrupt is delivered: in the signal handler itself on unix (see
/// [`note_interrupts`]), so code that sees another effect of the same cancel (a prompt reading
/// the EOF of a closed stdin) knows of it first; by [`hold_locks`] elsewhere.
static SIGNALLED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Whether an interrupt (Ctrl-C, SIGTERM, SIGHUP) came since [`note_interrupts`] (or since the
/// last hold of locks ended).
pub fn signalled() -> bool {
    SIGNALLED.load(std::sync::atomic::Ordering::SeqCst)
}

/// Whether oxid was started with SIGHUP ignored (`nohup oxid apply &`): then nothing listens
/// for it, which would replace that disposition, and logging out does not interrupt the run.
/// Read once, before any handler is set (`main` asks first).
pub fn hangup_ignored() -> bool {
    #[cfg(unix)]
    {
        static IGNORED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *IGNORED.get_or_init(|| {
            // SAFETY: reads SIGHUP's current action into a zeroed sigaction; sets nothing.
            unsafe {
                let mut old: libc::sigaction = std::mem::zeroed();
                libc::sigaction(libc::SIGHUP, std::ptr::null(), &mut old) == 0
                    && old.sa_sigaction == libc::SIG_IGN
            }
        })
    }
    #[cfg(not(unix))]
    false
}

/// A listener for SIGHUP, or `None` when it is ignored (see [`hangup_ignored`]).
#[cfg(unix)]
pub(crate) fn hangup_signal() -> Result<Option<tokio::signal::unix::Signal>> {
    use tokio::signal::unix::{signal, SignalKind};
    match hangup_ignored() {
        true => Ok(None),
        false => Ok(Some(signal(SignalKind::hangup())?)),
    }
}

/// The next SIGHUP of `hup` (never, without one).
#[cfg(unix)]
pub(crate) async fn hangup(hup: &mut Option<tokio::signal::unix::Signal>) {
    match hup {
        Some(h) => {
            h.recv().await;
        }
        None => std::future::pending().await,
    }
}

/// Note every later SIGINT, SIGTERM and SIGHUP (unless ignored) in [`signalled`]; after a SIGHUP
/// failed output is dropped (the terminal is gone). Called only where tokio also listens for
/// them (their default action is replaced for good either way).
pub fn note_interrupts() {
    #[cfg(unix)]
    {
        static ONCE: std::sync::Once = std::sync::Once::new();
        ONCE.call_once(|| {
            let hup = (!hangup_ignored()).then_some(libc::SIGHUP);
            for signal in [libc::SIGINT, libc::SIGTERM].into_iter().chain(hup) {
                // SAFETY: the action only stores to atomics, which is async-signal-safe.
                let noted = unsafe {
                    signal_hook_registry::register(signal, move || {
                        if signal == libc::SIGHUP {
                            crate::stdout::HUNG_UP.store(true, std::sync::atomic::Ordering::SeqCst);
                        }
                        SIGNALLED.store(true, std::sync::atomic::Ordering::SeqCst)
                    })
                };
                if let Err(e) = noted {
                    tracing::warn!("cannot note signal {signal}: {e}");
                }
            }
        });
    }
}

/// Windows: note console events (Ctrl-C, Ctrl-Break, closing) in [`signalled`] as they come, as
/// unix notes signals, so one between the lock wait and the hold is not lost. Added after
/// tokio's handler, so it runs first, and passes each event on to it.
#[cfg(windows)]
fn note_console_events() {
    unsafe extern "system" fn noted(event: u32) -> i32 {
        // CTRL_C_EVENT, CTRL_BREAK_EVENT, CTRL_CLOSE_EVENT: those `Interrupts` listens for.
        if event <= 2 {
            SIGNALLED.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        0 // not handled here: the next handler (tokio's) gets it too
    }
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        // SAFETY: registers a handler that only stores to an atomic; it stays for the process.
        let added =
            unsafe { windows_sys::Win32::System::Console::SetConsoleCtrlHandler(Some(noted), 1) };
        if added == 0 {
            tracing::warn!(
                "cannot note console events: {}",
                std::io::Error::last_os_error()
            );
        }
    });
}

/// Set by a second interrupt: the run stops now, and its last state calls (the lock release,
/// its run record) wait only briefly (see [`stopping_now`]).
static STOPPING_NOW: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Whether a second interrupt asked to stop at once.
pub fn stopping_now() -> bool {
    STOPPING_NOW.load(std::sync::atomic::Ordering::SeqCst)
}

/// After a second interrupt: a third one exits (130) at once, providers killed.
fn exit_on_next(mut interrupts: Interrupts) {
    let Ok(rt) = tokio::runtime::Handle::try_current() else {
        return;
    };
    rt.spawn(async move {
        interrupts.next().await;
        crate::provider::transport::kill_live_providers();
        #[allow(clippy::disallowed_methods)] // as `ephemeral::close_on_interrupt`'s exit
        std::process::exit(130);
    });
}

/// Start no new resource operations (those in progress finish): state could not be saved.
pub fn request_stop() {
    STOP.store(true, std::sync::atomic::Ordering::SeqCst);
}

/// Run `work` while holding the locks `lock_ids` (taken with `ttl_secs`): every `ttl_secs / 4`
/// their expiry is moved `ttl_secs` ahead, so a long run keeps them while a crashed one still
/// loses them after the TTL. Releasing the locks stays with the caller, on every path.
///
/// The first Ctrl-C (or SIGTERM, or SIGHUP) stops new operations and has providers asked to stop the
/// ones in progress (see [`interrupted`]); once those answer and what they report is saved,
/// it returns [`Interrupted`]; a second one returns it at once. One that came while the locks
/// were taken (see [`signalled`]) returns it before `work` starts. If the locks cannot be
/// renewed (lost, or the database refuses or hangs until the next renewal is due), new
/// operations stop and providers are asked to stop as on a first Ctrl-C, and that error is
/// returned after the rest answer.
pub async fn hold_locks<T>(
    backend: &dyn super::backend::StateBackend,
    lock_ids: &[String],
    ttl_secs: u64,
    work: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    hold(backend, lock_ids, ttl_secs, false, work).await
}

/// [`hold_locks`] for a key change (`state encryption ...`): the first Ctrl-C stops it at the
/// next batch boundary (see [`stop_requested`]), where a later run of the command resumes it,
/// and a change that finishes anyway is a success.
pub async fn hold_key_change<T>(
    backend: &dyn super::backend::StateBackend,
    lock_ids: &[String],
    ttl_secs: u64,
    work: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    hold(backend, lock_ids, ttl_secs, true, work).await
}

/// [`RENEWING`] for its lifetime, also where the heartbeat is dropped mid-renewal.
struct Renewing;

impl Renewing {
    fn start() -> Self {
        RENEWING.store(true, std::sync::atomic::Ordering::SeqCst);
        Renewing
    }
}

impl Drop for Renewing {
    fn drop(&mut self) {
        RENEWING.store(false, std::sync::atomic::Ordering::SeqCst);
        RENEWAL_DONE.notify_waiters();
    }
}

/// The heartbeat's [`RENEWAL_DUE`]: cleared however it ends.
struct Heartbeat;

impl Drop for Heartbeat {
    fn drop(&mut self) {
        renewal_due(None);
    }
}

async fn hold<T>(
    backend: &dyn super::backend::StateBackend,
    lock_ids: &[String],
    ttl_secs: u64,
    key_change: bool,
    work: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    use std::sync::atomic::Ordering;

    let lost = std::sync::Mutex::new(None::<anyhow::Error>);
    let period = std::time::Duration::from_millis(ttl_secs.saturating_mul(250).max(1));
    let heartbeat = async {
        let mut every = tokio::time::interval(period);
        every.tick().await; // the first tick is immediate
                            // The locks' expiry is at most a TTL after the last renewal that succeeded (or after
                            // they were taken, just before this).
        let mut renewed = tokio::time::Instant::now();
        let _due = Heartbeat;
        renewal_due(Some(renewed + period));
        // The wall clock too: the monotonic one may not count a machine's sleep.
        let mut renewed_at = std::time::SystemTime::now();
        loop {
            every.tick().await;
            // A renewal may take until three quarters of the TTL have passed since the last one
            // was sent, a quarter before the locks expire: a slow answer, or this task not
            // polled while the work holds the thread (a long synchronous batch), is waited for,
            // and a failed try (a database blip) is retried. Then the run stops rather than go
            // on unprotected.
            let limit = renewed + period * 3;
            let renewing = Renewing::start();
            let failed = loop {
                let sent = tokio::time::Instant::now();
                let renew = async {
                    // Test hooks (debug builds): the database hangs, or refuses, or is slow.
                    if crate::executor::test_fault("hang-renew", "run") {
                        std::future::pending::<()>().await;
                    }
                    if crate::executor::test_fault("fail-renew", "run") {
                        anyhow::bail!("injected renewal failure");
                    }
                    // Or answers after a second (a new pool connection, a far database).
                    if crate::executor::test_fault("slow-renew", "run") {
                        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                    }
                    backend.renew_locks(lock_ids, ttl_secs).await
                };
                let retry = std::time::Duration::from_secs(1).min(period / 4);
                match tokio::time::timeout_at(limit, renew).await {
                    Ok(Ok(())) => {
                        // The database's new expiry is at least a TTL after this was sent.
                        renewed = sent;
                        renewal_due(Some(sent + period));
                        renewed_at = std::time::SystemTime::now();
                        break None;
                    }
                    Ok(Err(e)) if e.downcast_ref::<super::error::StateError>().is_some() => {
                        break Some(e)
                    }
                    Ok(Err(e)) if tokio::time::Instant::now() + retry < limit => {
                        tracing::warn!("failed to renew state locks (retrying): {e:#}");
                        tokio::time::sleep(retry).await;
                    }
                    Ok(Err(e)) => break Some(e),
                    Err(_) => {
                        // Past the whole lease (this process was stopped, or the machine
                        // slept): not a slow database.
                        let since = renewed
                            .elapsed()
                            .max(renewed_at.elapsed().unwrap_or_default());
                        break Some(match since.as_secs() >= ttl_secs {
                            true => anyhow::anyhow!(
                                "their lease expired: no renewal for {}s, more than the {ttl_secs}s \
                                 lease (was this process stopped, or the machine asleep?)",
                                since.as_secs()
                            ),
                            false => anyhow::anyhow!("renewing them timed out"),
                        });
                    }
                }
            };
            if failed.is_some() {
                renewal_due(None);
            }
            drop(renewing);
            if let Some(e) = failed {
                let e = e.context(
                    "the state locks could not be renewed, so other runs may take them over; no new \
                     operations start, and providers are asked to stop the operations in progress. \
                     What they report may not be saved: run `oxid state pending inspect` to see what \
                     needs reconciling, then `oxid plan`",
                );
                tracing::error!("{e:#}");
                // As the first Ctrl-C: another run may soon change the same objects.
                STOP.store(true, Ordering::SeqCst);
                INTERRUPTED.store(true, Ordering::SeqCst);
                INTERRUPT.notify_waiters();
                *lost.lock().unwrap_or_else(|p| p.into_inner()) = Some(e);
                std::future::pending::<()>().await;
            }
        }
    };
    // An interrupt while the locks were taken: the work never starts.
    let mut interrupts = Interrupts::new()?;
    if SIGNALLED.load(Ordering::SeqCst) {
        SIGNALLED.store(false, Ordering::SeqCst);
        return Err(Interrupted.into());
    }
    // A previous hold in this process (a library caller, a test) must not stop this one.
    STOP.store(false, Ordering::SeqCst);
    INTERRUPTED.store(false, Ordering::SeqCst);
    // And again however this returns: a later hold in this process starts uninterrupted.
    struct ResetInterrupted;
    impl Drop for ResetInterrupted {
        fn drop(&mut self) {
            INTERRUPTED.store(false, Ordering::SeqCst);
            SIGNALLED.store(false, Ordering::SeqCst);
        }
    }
    let _reset = ResetInterrupted;
    let mut interrupted = false;
    tokio::pin!(work, heartbeat);
    loop {
        tokio::select! {
            out = &mut work => {
                let lost_err = lost.lock().unwrap_or_else(|p| p.into_inner()).take();
                if interrupted || lost_err.is_some() {
                    // Its own error may name a file of unsaved objects: shown, not dropped.
                    if let Err(e) = &out {
                        if !e.is::<Interrupted>() {
                            eprintln!("Error: {e:#}");
                        }
                    }
                }
                if interrupted && !(key_change && out.is_ok() && lost_err.is_none()) {
                    return Err(Interrupted.into());
                }
                if let Some(e) = lost_err {
                    return Err(e);
                }
                return out;
            }
            _ = &mut heartbeat, if !lock_ids.is_empty() && ttl_secs > 0 => {}
            now = interrupts.next() => {
                if interrupted || now {
                    STOPPING_NOW.store(true, Ordering::SeqCst);
                    // From here a further interrupt exits at once, whatever is still waited
                    // for (the database, when it is gone).
                    exit_on_next(interrupts);
                    return Err(Interrupted.into());
                }
                interrupted = true;
                SIGNALLED.store(true, Ordering::SeqCst);
                STOP.store(true, Ordering::SeqCst);
                INTERRUPTED.store(true, Ordering::SeqCst);
                INTERRUPT.notify_waiters();
                match key_change {
                    true => eprintln!(
                        "\nInterrupt received: the key change stops after the batch in progress; \
                         run the command again to resume it. Press Ctrl-C again to stop now (it \
                         resumes the same way)."
                    ),
                    false => eprintln!(
                        "\nInterrupt received: nothing new starts, and providers are asked to stop the \
                         operations in progress (they usually cancel them). What they report is saved: \
                         a partial object a create returns is kept as tainted, and a create that \
                         returns none stays in `oxid state pending inspect`, as it may have made the \
                         object anyway. Press Ctrl-C again to stop now, which can leave resources \
                         that exist but are not in state."
                    ),
                }
            }
        }
    }
}

/// Ctrl-C, SIGTERM and SIGHUP (a closed terminal or SSH session), listened to for the whole
/// hold (or lock wait) so none is missed between polls.
pub struct Interrupts {
    #[cfg(unix)]
    int: tokio::signal::unix::Signal,
    #[cfg(unix)]
    term: tokio::signal::unix::Signal,
    #[cfg(unix)]
    hup: Option<tokio::signal::unix::Signal>,
    /// Ctrl-C, Ctrl-Break and closing the console; `None` where no console handler could be
    /// set (then no console event can arrive either).
    #[cfg(windows)]
    console: Option<(
        tokio::signal::windows::CtrlC,
        tokio::signal::windows::CtrlBreak,
        tokio::signal::windows::CtrlClose,
    )>,
}

impl Interrupts {
    pub fn new() -> Result<Self> {
        note_interrupts();
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            Ok(Self {
                int: signal(SignalKind::interrupt())?,
                term: signal(SignalKind::terminate())?,
                hup: hangup_signal()?,
            })
        }
        #[cfg(windows)]
        {
            use tokio::signal::windows::{ctrl_break, ctrl_c, ctrl_close};
            let console = match (ctrl_c(), ctrl_break(), ctrl_close()) {
                (Ok(c), Ok(b), Ok(x)) => Some((c, b, x)),
                _ => None,
            };
            // After tokio's: console handlers run last added first.
            note_console_events();
            Ok(Self { console })
        }
        #[cfg(not(any(unix, windows)))]
        Ok(Self {})
    }

    /// The next interrupt; `true` when it allows no graceful stop (the console window is
    /// closing, and Windows ends the process about 5 seconds after), as a second Ctrl-C.
    pub async fn next(&mut self) -> bool {
        #[cfg(unix)]
        tokio::select! {
            _ = self.int.recv() => false,
            _ = self.term.recv() => false,
            _ = hangup(&mut self.hup) => false,
        }
        #[cfg(windows)]
        match &mut self.console {
            Some((c, b, x)) => tokio::select! {
                _ = c.recv() => false,
                _ = b.recv() => false,
                _ = x.recv() => true,
            },
            None => std::future::pending().await,
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = tokio::signal::ctrl_c().await;
            false
        }
    }
}
