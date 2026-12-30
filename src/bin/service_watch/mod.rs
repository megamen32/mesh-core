//! Ends a service that hangs as a whole, so that its manager starts it again.
//! Only the process that started this daemon is ever ended, and only after it
//! asked for that itself. Its number is compared with our parent's right before
//! each signal: while the kernel names it as our parent, no stranger has it.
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

static DEADLINE: Mutex<Option<(i32, Instant)>> = Mutex::new(None);
static WATCHING: Once = Once::new();
static LAST_RESTART: OnceLock<PathBuf> = OnceLock::new();

/// Names the file whose age is that of the last restart. This daemon ends with
/// the service, so its own memory would not do.
pub fn remember_restarts_beside(socket: &Path) {
    let _ = LAST_RESTART.set(socket.with_extension("restarted"));
}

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
    *DEADLINE.lock().unwrap() = watched.and_then(|(pid, after)| Some((pid, Instant::now().checked_add(after)?)));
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
        let pid = due.0;
        if !LAST_RESTART.get().is_some_and(|note| may_restart(note)) {
            if refused != Some(due) {
                eprintln!("mesh: the service that started this daemon (pid {pid}) went silent; it was restarted within the hour, or that cannot be noted, so it is left alone");
                refused = Some(due);
            }
            std::thread::sleep(Duration::from_secs(30));
            continue;
        }
        eprintln!("mesh: the service that started this daemon (pid {pid}) went silent and is being restarted");
        if !end(due) {
            // It works after all, so there was no restart.
            if let Some(note) = LAST_RESTART.get() { let _ = std::fs::remove_file(note); }
            continue;
        }
        // The restarted service starts a daemon of its own. Leave in order, so that
        // no socket stays in its way; a daemon that hangs too just ends.
        unsafe { libc::kill(libc::getpid(), libc::SIGTERM); }
        std::thread::sleep(LAST_WORDS);
        std::process::exit(1);
    }
}

/// The watched process and when its time ran out, once it did.
fn overdue() -> Option<(i32, Instant)> {
    DEADLINE.lock().unwrap().filter(|(_, at)| Instant::now() >= *at)
}

/// SIGABRT lets a program that still runs report its stacks; SIGKILL ends one
/// that does not. Tells whether the process is gone: one that survives SIGABRT
/// and calls again works after all.
fn end(due: (i32, Instant)) -> bool {
    let (pid, _) = due;
    for signal in [libc::SIGABRT, libc::SIGKILL] {
        let renewed = overdue() != Some(due);
        if parent() != pid { return true; }
        if renewed { return false; }
        unsafe { libc::kill(pid, signal); }
        let until = Instant::now() + LAST_WORDS;
        while parent() == pid && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    parent() != pid
}

fn parent() -> i32 { unsafe { libc::getppid() } }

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
