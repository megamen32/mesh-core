//! Ends a service that hangs as a whole, so that its manager starts it again.
//! Only the process that started this daemon is ever ended, and only after it
//! asked for that itself. Its number is compared with our parent's right before
//! each signal: while the kernel names it as our parent, no stranger has it.
use serde::Deserialize;
use std::sync::{Mutex, Once};
use std::time::{Duration, Instant};

const MAX_SILENCE_MS: u64 = 3_600_000;
/// How long the stopped service may write down where it hung.
const LAST_WORDS: Duration = Duration::from_secs(10);

static DEADLINE: Mutex<Option<(i32, Instant)>> = Mutex::new(None);
static WATCHING: Once = Once::new();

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

fn guard() {
    loop {
        std::thread::sleep(Duration::from_millis(500));
        let Some(due) = overdue() else { continue };
        let pid = due.0;
        eprintln!("mesh: the service that started this daemon (pid {pid}) went silent and is being restarted");
        if !end(due) { continue; }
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
