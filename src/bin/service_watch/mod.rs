//! Ends a service that hangs as a whole, so that its manager starts it again.
//! Only the process that started this daemon is ever ended, and only after it
//! asked for that itself. Its number is compared with our parent's right before
//! each signal: while the kernel names it as our parent, no stranger has it.
//! Windows names no parent: there it is the process whose open handle this
//! daemon keeps, opened once and only when it is older than this daemon.
use serde::Deserialize;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, Once, OnceLock};
use std::time::{Duration, Instant, SystemTime};

const MAX_SILENCE_MS: u64 = 3_600_000;
/// How long the stopped service may write down where it hung.
const LAST_WORDS: Duration = Duration::from_secs(10);
/// A service that hangs again so soon is not helped by one more restart.
const BETWEEN_RESTARTS: Duration = Duration::from_secs(3600);

#[derive(Clone, Copy, PartialEq, Eq)]
struct WatchDeadline {
    pid: i32,
    ready_at: Instant,
    at: Instant,
    last_success_unix_ms: Option<u128>,
}

static DEADLINE: Mutex<Option<WatchDeadline>> = Mutex::new(None);
static WATCHING: Once = Once::new();
static LAST_RESTART: OnceLock<PathBuf> = OnceLock::new();
/// Set when the service has been ended and the daemon must leave.
static LEAVING: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// Names the file whose age is that of the last restart. This daemon ends with
/// the service, so its own memory would not do.
pub fn remember_restarts_beside(socket: &Path) {
    let _ = LAST_RESTART.set(socket.with_extension("restarted"));
}

/// Resolves when the watch has ended the service and the daemon must leave.
pub async fn leaving() { LEAVING.notified().await }

/// How long the service vouches for itself, and after how much silence it wants
/// to be restarted.
pub fn request(body: &[u8]) -> Option<(Duration, Option<Duration>)> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Ready { for_ms: u64, restart_after_ms: Option<u64> }
    let Ready { for_ms, restart_after_ms } = serde_json::from_slice(body).ok()?;
    let bounded = for_ms <= super::MAX_WITHDRAWAL_MS && restart_after_ms.is_none_or(|ms| ms > for_ms && ms <= MAX_SILENCE_MS);
    bounded.then(|| (Duration::from_millis(for_ms), restart_after_ms.map(Duration::from_millis)))
}

/// Tells whether the caller will be restarted when it falls silent.
pub fn watch(caller: Option<i32>, restart_after: Option<Duration>) -> bool {
    // Somebody else's call says nothing about the watched process.
    if caller != Some(parent()) { return false; }
    let watched = caller.zip(restart_after);
    *DEADLINE.lock().unwrap() = watched.and_then(|(pid, after)| {
        let ready_at = Instant::now();
        Some(WatchDeadline {
            pid, ready_at, at: ready_at.checked_add(after)?,
            last_success_unix_ms: SystemTime::now().duration_since(std::time::UNIX_EPOCH).ok().map(|age| age.as_millis()),
        })
    });
    if watched.is_some() {
        // A thread of its own: the daemon's runtime has other work to do.
        WATCHING.call_once(|| { std::thread::spawn(guard); });
    }
    watched.is_some()
}

/// Allows a restart and notes it, unless there was one within the hour.
fn may_restart(note: &Path) -> bool {
    match std::fs::metadata(note).and_then(|file| file.modified()) {
        Ok(at) => match SystemTime::now().duration_since(at) {
            Ok(age) if age < BETWEEN_RESTARTS => return false,
            Ok(_) => {}
            // The clock went back. Count the hour from now, not from that future.
            Err(_) => {
                let _ = std::fs::write(note, "restarted\n");
                return false;
            }
        },
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(_) => return false,
    }
    std::fs::write(note, "restarted\n").is_ok()
}

fn guard() {
    let mut refused = None;
    loop {
        std::thread::sleep(Duration::from_millis(500));
        let Some(due) = overdue() else { continue };
        let pid = due.pid;
        if !LAST_RESTART.get().is_some_and(|note| may_restart(note)) {
            if refused != Some(due) {
                eprintln!("mesh: the service that started this daemon (pid {pid}) went silent; it was restarted within the hour, or that cannot be noted, so it is left alone");
                refused = Some(due);
            }
            std::thread::sleep(Duration::from_secs(30));
            continue;
        }
        // The last successful readiness is an observed receipt, not a guess
        // about why the service stopped responding. Keep the monotonic duration
        // even if the wall clock moved backwards; never invent a Windows stack.
        let elapsed_ms = due.ready_at.elapsed().as_millis();
        let last_success = due.last_success_unix_ms.map(|time| time.to_string()).unwrap_or_else(|| "unknown".into());
        eprintln!("mesh: the service that started this daemon (pid {pid}) went silent and is being restarted; reason=ready_timeout elapsed_ms={elapsed_ms} last_success_unix_ms={last_success}");
        if !end(due) {
            // It works after all, so there was no restart.
            if let Some(note) = LAST_RESTART.get() { let _ = std::fs::remove_file(note); }
            continue;
        }
        // The restarted service starts a daemon of its own. Leave in order, so that
        // no socket stays in its way; a daemon that hangs too just ends.
        LEAVING.notify_one();
        std::thread::sleep(LAST_WORDS);
        std::process::exit(1);
    }
}

/// The watched process and when its time ran out, once it did.
fn overdue() -> Option<WatchDeadline> {
    DEADLINE.lock().unwrap().filter(|due| Instant::now() >= due.at)
}

/// SIGABRT lets a program that still runs report its stacks; SIGKILL ends one
/// that does not. Tells whether the process is gone: one that survives SIGABRT
/// and calls again works after all. Windows has no such signal and ends the
/// process at once.
fn end(due: WatchDeadline) -> bool {
    let pid = due.pid;
    for signal in SIGNALS {
        let renewed = overdue() != Some(due);
        if parent() != pid { return true; }
        if renewed { return false; }
        end_process(pid, signal);
        let until = Instant::now() + LAST_WORDS;
        while parent() == pid && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    parent() != pid
}

#[cfg(unix)]
const SIGNALS: [i32; 2] = [libc::SIGABRT, libc::SIGKILL];

#[cfg(unix)]
fn end_process(pid: i32, signal: i32) { unsafe { libc::kill(pid, signal); } }

#[cfg(unix)]
fn parent() -> i32 { unsafe { libc::getppid() } }

#[cfg(windows)]
const SIGNALS: [u32; 1] = [1];

#[cfg(windows)]
fn end_process(pid: i32, code: u32) { windows::end(pid, code); }

#[cfg(windows)]
fn parent() -> i32 { windows::parent() }

/// The parent of this daemon on Windows, where the system names none.
#[cfg(windows)]
mod windows {
    use std::ffi::c_void;
    use std::sync::OnceLock;

    type Handle = *mut c_void;
    const INVALID: isize = -1;
    const SNAP_PROCESSES: u32 = 0x0000_0002;
    const TERMINATE: u32 = 0x0001;
    const QUERY_LIMITED: u32 = 0x1000;
    const SYNCHRONIZE: u32 = 0x0010_0000;
    const WAIT_TIMEOUT: u32 = 0x0000_0102;

    /// PROCESSENTRY32W
    #[repr(C)]
    struct ProcessEntry {
        size: u32, usage: u32, pid: u32, heap: usize, module: u32, threads: u32, parent: u32, priority: i32, flags: u32, image: [u16; 260],
    }

    #[link(name = "kernel32")]
    extern "system" {
        fn GetCurrentProcess() -> Handle;
        fn GetCurrentProcessId() -> u32;
        fn CreateToolhelp32Snapshot(flags: u32, process: u32) -> Handle;
        fn Process32FirstW(snapshot: Handle, entry: *mut ProcessEntry) -> i32;
        fn Process32NextW(snapshot: Handle, entry: *mut ProcessEntry) -> i32;
        fn OpenProcess(access: u32, inherit: i32, id: u32) -> Handle;
        fn GetProcessTimes(process: Handle, creation: *mut u64, exit: *mut u64, kernel: *mut u64, user: *mut u64) -> i32;
        fn TerminateProcess(process: Handle, code: u32) -> i32;
        fn WaitForSingleObject(object: Handle, milliseconds: u32) -> u32;
        fn CloseHandle(object: Handle) -> i32;
    }

    /// The process that started this daemon. Its open handle keeps the system
    /// from giving its number to another process.
    struct Parent { pid: u32, handle: Handle }

    // SAFETY: a process handle may be waited on and used from any thread.
    unsafe impl Send for Parent {}
    unsafe impl Sync for Parent {}

    static PARENT: OnceLock<Option<Parent>> = OnceLock::new();

    fn born(process: Handle) -> Option<u64> {
        let (mut creation, mut exit, mut kernel, mut user) = (0u64, 0u64, 0u64, 0u64);
        // SAFETY: the kernel writes one FILETIME into each of the four values.
        let answered = unsafe { GetProcessTimes(process, &mut creation, &mut exit, &mut kernel, &mut user) };
        (answered != 0).then_some(creation)
    }

    fn open_parent() -> Option<Parent> {
        // SAFETY: the snapshot is closed before this returns, `entry` is as large
        // as it says, and the process handle stays open in `Parent`.
        unsafe {
            let own = GetCurrentProcessId();
            let snapshot = CreateToolhelp32Snapshot(SNAP_PROCESSES, 0);
            if snapshot.is_null() || snapshot as isize == INVALID { return None; }
            let mut entry: ProcessEntry = std::mem::zeroed();
            entry.size = std::mem::size_of::<ProcessEntry>() as u32;
            let mut creator = None;
            let mut more = Process32FirstW(snapshot, &mut entry);
            while more != 0 {
                if entry.pid == own { creator = Some(entry.parent); break; }
                more = Process32NextW(snapshot, &mut entry);
            }
            CloseHandle(snapshot);
            let pid = creator.filter(|pid| *pid != 0)?;
            let handle = OpenProcess(TERMINATE | QUERY_LIMITED | SYNCHRONIZE, 0, pid);
            if handle.is_null() { return None; }
            // A number that now belongs to a process younger than this daemon never was its parent.
            if !matches!((born(handle), born(GetCurrentProcess())), (Some(parent), Some(own)) if parent <= own) {
                CloseHandle(handle);
                return None;
            }
            Some(Parent { pid, handle })
        }
    }

    /// Our parent's number while it lives, none once it is gone.
    pub fn parent() -> i32 {
        match PARENT.get_or_init(open_parent) {
            // SAFETY: the handle is open for the life of the daemon.
            Some(parent) if unsafe { WaitForSingleObject(parent.handle, 0) } == WAIT_TIMEOUT => parent.pid as i32,
            _ => 0,
        }
    }

    pub fn end(pid: i32, code: u32) {
        let Some(parent) = PARENT.get().and_then(Option::as_ref) else { return };
        if parent.pid != pid as u32 { return; }
        // SAFETY: the handle was opened with the right to end that process.
        unsafe { TerminateProcess(parent.handle, code); }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_bounds_both_periods() {
        let seconds = Duration::from_secs;
        assert_eq!(request(br#"{"for_ms":10000}"#), Some((seconds(10), None)));
        assert_eq!(request(br#"{"for_ms":10000,"restart_after_ms":300000}"#), Some((seconds(10), Some(seconds(300)))));
        for bad in [r#"{}"#, r#"{"for_ms":600001}"#, r#"{"for_ms":-1}"#, r#"{"for_ms":10000,"restart_after_ms":10000}"#,
            r#"{"for_ms":1,"restart_after_ms":3600001}"#, r#"{"for_ms":1,"pid":7}"#] {
            assert_eq!(request(bad.as_bytes()), None, "{bad}");
        }
    }

    #[test]
    fn a_service_is_restarted_once_an_hour() {
        let directory = tempfile::tempdir().unwrap();
        let note = directory.path().join("core.restarted");
        let at = |time| std::fs::File::options().write(true).open(&note).unwrap().set_modified(time).unwrap();
        assert!(may_restart(&note), "the first restart");
        assert!(!may_restart(&note), "another one at once");
        at(SystemTime::now() - BETWEEN_RESTARTS + Duration::from_secs(60));
        assert!(!may_restart(&note), "within the hour");
        at(SystemTime::now() - BETWEEN_RESTARTS);
        assert!(may_restart(&note), "an hour later");
        at(SystemTime::now() + Duration::from_secs(86_400));
        assert!(!may_restart(&note), "the clock went back a day");
        assert!(std::fs::metadata(&note).unwrap().modified().unwrap() <= SystemTime::now(), "the hour counts from now");
        assert!(!may_restart(&directory.path().join("missing/core.restarted")), "a restart that cannot be noted");
    }

    #[test]
    fn only_the_process_that_started_the_daemon_is_restarted() {
        assert!(!watch(Some(std::process::id() as i32), Some(Duration::from_secs(3600))));
        assert!(!watch(None, Some(Duration::from_secs(3600))));
        assert!(!watch(Some(parent()), None));
        assert!(DEADLINE.lock().unwrap().is_none());
        assert!(watch(Some(parent()), Some(Duration::from_secs(3600))));
        assert!(!watch(Some(std::process::id() as i32), None));
        assert!(DEADLINE.lock().unwrap().is_some(), "somebody else's call ended the watch");
        assert!(!watch(Some(parent()), None), "a call without the period ends the watch");
    }
}
