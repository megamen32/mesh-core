//! Durable owner-scoped job records and pure state transitions.
use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, fs::{self, DirBuilder, File, OpenOptions}, io::Write, os::{fd::AsRawFd, unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt}}, path::{Path, PathBuf}};

const MAX_FILE: u64 = 16 * 1024 * 1024;
const MAX_EVENTS: usize = 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy { pub side_effect_free: bool, pub streaming: bool, pub cacheable: bool, pub max_attempts: u32 }

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status { Queued, Running, Succeeded, Failed, Cancelled, Unknown }

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Progress { pub cursor: u64, pub epoch: u64, pub attempt: u32, pub at_ms: u64, pub phase: String, pub processed: u64, pub total: u64, pub details: Option<serde_json::Value> }

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Job {
    pub id: String, pub owner: String, pub operation: String, pub created_ms: u64,
    #[serde(default = "initial_epoch")]
    pub epoch: u64,
    pub policy: Policy, pub status: Status, pub result: Option<Vec<u8>>,
    #[serde(default)]
    pub request_digest: Option<String>,
    #[serde(default, skip_serializing_if="Option::is_none")]
    pub constraints: Option<Constraints>,
    #[serde(default)]
    pub winner: Option<u32>,
    pub active_attempts: BTreeSet<u32>, pub last_attempt: u32, pub cursor: u64, pub events: Vec<Progress>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Constraints { pub warm_only:bool, pub allowed_nodes:Option<Vec<String>>, pub latency_budget_ms:Option<u64>, pub deadline_at_ms:Option<u64> }

fn valid_id(id: &str) -> bool { !id.is_empty() && id.len() <= 128 && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_') }
fn initial_epoch() -> u64 { 1 }

impl Job {
    pub fn new(id: &str, owner: &str, operation: &str, created_ms: u64, policy: Policy) -> Result<Self> {
        ensure!(valid_id(id) && !owner.is_empty() && owner.len() <= 256 && !operation.is_empty() && operation.len() <= 256, "invalid job identity");
        ensure!((1..=8).contains(&policy.max_attempts), "invalid attempt limit");
        Ok(Self { id:id.into(), owner:owner.into(), operation:operation.into(), created_ms, epoch:1, policy, status:Status::Queued, result:None, request_digest:None, constraints:None, winner:None, active_attempts:BTreeSet::new(), last_attempt:0, cursor:0, events:vec![] })
    }
    pub fn events_after(&self, cursor: u64) -> Result<Vec<Progress>> {
        ensure!(cursor <= self.cursor, "cursor ahead of job");
        if let Some(first) = self.events.first() { ensure!(cursor.saturating_add(1) >= first.cursor, "cursor expired; resync required"); }
        Ok(self.events.iter().filter(|e| e.cursor > cursor).cloned().collect())
    }
}

#[derive(Clone, Debug)]
pub enum Event {
    Started { attempt:u32, at_ms:u64 },
    Progress { attempt:u32, at_ms:u64, phase:String, processed:u64, total:u64 },
    Upstream { attempt:u32, epoch:u64, at_ms:u64, version:u32, details:serde_json::Value },
    Completed { attempt:u32, at_ms:u64, result:Vec<u8> },
    Failed { attempt:u32, at_ms:u64, reason:String },
    OutcomeUnknown { attempt:u32, at_ms:u64 },
    Recovered { at_ms:u64 },
    Expired { at_ms:u64 },
    Cancelled { at_ms:u64 },
}

pub fn retry_allowed(policy: &Policy, attempts_started: u32) -> bool {
    policy.side_effect_free && !policy.streaming && attempts_started > 0 && attempts_started < policy.max_attempts
}

/// Speculation requires an explicit operator width and an inspectable non-streaming request.
pub fn speculation_width(policy:&Policy, configured:u32, requested:u32, body:&[u8]) -> u32 {
    if !policy.side_effect_free || policy.streaming || configured < 2 { return 1; }
    let Ok(value)=serde_json::from_slice::<serde_json::Value>(body) else { return 1; };
    let Some(object)=value.as_object() else { return 1; };
    if !matches!(object.get("stream"),None | Some(serde_json::Value::Bool(false))) { return 1; }
    configured.min(requested).min(policy.max_attempts).min(8).max(1)
}

pub fn apply(mut job: Job, event: Event) -> Result<Job> {
    if let Event::Completed { attempt, result, .. } = &event {
        if job.status == Status::Succeeded && job.winner == Some(*attempt) && job.result.as_deref() == Some(result.as_slice()) { return Ok(job); }
    }
    let safe_retry = job.status == Status::Unknown && matches!(&event, Event::Started { .. }) && retry_allowed(&job.policy, job.last_attempt);
    ensure!(matches!(job.status, Status::Queued | Status::Running) || safe_retry, "job already terminal");
    let (attempt, at_ms, phase, processed, total, details) = match event {
        Event::Started { attempt, at_ms } => {
            ensure!(attempt == job.last_attempt + 1 && attempt <= job.policy.max_attempts, "invalid attempt");
            ensure!(attempt == 1 || retry_allowed(&job.policy, job.last_attempt), "retry not allowed");
            job.last_attempt = attempt; job.active_attempts.insert(attempt); job.status = Status::Running;
            (attempt, at_ms, "running".to_owned(), 0, 0, None)
        }
        Event::Progress { attempt, at_ms, phase, processed, total } => {
            ensure!(job.active_attempts.contains(&attempt) && !phase.is_empty() && phase.len() <= 128 && (total == 0 || processed <= total), "invalid progress");
            (attempt, at_ms, phase, processed, total, None)
        }
        Event::Upstream { attempt, epoch, at_ms, version, details } => {
            ensure!(epoch == job.epoch && job.active_attempts.contains(&attempt) && version > 0 && serde_json::to_vec(&details)?.len() <= 64 * 1024, "invalid upstream progress");
            (attempt, at_ms, "upstream".into(), 0, 0, Some(serde_json::json!({"version":version,"event":details})))
        }
        Event::Completed { attempt, at_ms, result } => {
            ensure!(job.active_attempts.contains(&attempt) && result.len() <= 8 * 1024 * 1024, "invalid completion");
            job.status = Status::Succeeded; job.result = Some(result); job.winner = Some(attempt);
            (attempt, at_ms, "done".into(), 0, 0, None)
        }
        Event::Failed { attempt, at_ms, reason } => {
            ensure!(job.active_attempts.remove(&attempt) && reason.len() <= 1024, "invalid failure");
            if job.active_attempts.is_empty() { job.status = if retry_allowed(&job.policy, job.last_attempt) { Status::Running } else { Status::Failed }; }
            let phase = if job.status == Status::Failed { "error" } else { "attempt_error" };
            (attempt, at_ms, phase.into(), 0, 0, Some(serde_json::json!({"reason":reason})))
        }
        Event::OutcomeUnknown { attempt, at_ms } => {
            ensure!(job.active_attempts.remove(&attempt), "invalid attempt");
            if job.active_attempts.is_empty() { job.status = Status::Unknown; }
            let phase = if job.status == Status::Unknown { "unknown" } else { "attempt_unknown" };
            (attempt, at_ms, phase.into(), 0, 0, None)
        }
        Event::Recovered { at_ms } => {
            let attempt=job.last_attempt;
            job.epoch=job.epoch.checked_add(1).context("epoch overflow")?;
            job.active_attempts.clear(); job.status=Status::Unknown;
            (attempt, at_ms, "unknown".into(), 0, 0, Some(serde_json::json!({"reason":"daemon_restarted"})))
        }
        Event::Expired { at_ms } => { ensure!(job.status==Status::Queued,"only queued jobs can expire before dispatch");job.status=Status::Failed;(0,at_ms,"error".into(),0,0,Some(serde_json::json!({"reason":"deadline_expired_before_dispatch"}))) }
        Event::Cancelled { at_ms } => { job.status = Status::Cancelled; (0, at_ms, "cancelled".into(), 0, 0, None) }
    };
    job.cursor = job.cursor.checked_add(1).context("cursor overflow")?;
    if job.events.len() == MAX_EVENTS { job.events.remove(0); }
    job.events.push(Progress { cursor:job.cursor, epoch:job.epoch, attempt, at_ms, phase, processed, total, details });
    Ok(job)
}

#[derive(Clone, Copy)]
pub enum Mode { Async, Hybrid { wait_ms:u64 } }
#[derive(Debug, PartialEq, Eq)]
pub enum Reply { Wait, Accepted { location:String }, Completed(Vec<u8>), Terminal(Status) }
pub fn respond(job: &Job, mode: Mode, now_ms: u64) -> Reply {
    if job.status == Status::Succeeded { return Reply::Completed(job.result.clone().unwrap_or_default()); }
    if matches!(job.status, Status::Failed | Status::Cancelled | Status::Unknown) { return Reply::Terminal(job.status); }
    if let Mode::Hybrid { wait_ms } = mode { if now_ms.saturating_sub(job.created_ms) < wait_ms { return Reply::Wait; } }
    Reply::Accepted { location:format!("/v1/jobs/{}", job.id) }
}

pub struct Store { root: PathBuf, _owner: Lock }
struct Lock(File);
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StageRecord { job_id:String, key:crate::progress_priors::Key, duration_ms:u64 }
impl Drop for Lock { fn drop(&mut self) { unsafe { libc::flock(self.0.as_raw_fd(), libc::LOCK_UN); } } }
impl Store {
    pub fn open(root: &Path) -> Result<Self> {
        let parent = fs::symlink_metadata(root)?;
        ensure!(parent.is_dir() && parent.mode() & 0o077 == 0, "job root must be private");
        let root = root.join("mesh-jobs-v1");
        match DirBuilder::new().mode(0o700).create(&root) { Ok(()) => (), Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (), Err(e) => return Err(e.into()) }
        let meta = fs::symlink_metadata(&root)?;
        ensure!(meta.is_dir() && meta.mode() & 0o077 == 0, "job directory must be private");
        let owner = OpenOptions::new().read(true).write(true).create(true).mode(0o600).custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC).open(root.join(".daemon.lock"))?;
        let result = unsafe { libc::flock(owner.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if result != 0 { return Err(std::io::Error::last_os_error().into()); }
        Ok(Self { root, _owner:Lock(owner) })
    }
    fn lock(&self, id: &str) -> Result<Lock> {
        ensure!(valid_id(id), "invalid job id");
        self.lock_file(&format!("{id}.lock"))
    }
    fn lock_file(&self, name:&str) -> Result<Lock> {
        let file = OpenOptions::new().read(true).write(true).create(true).mode(0o600).custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC).open(self.root.join(name))?;
        let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
        if result != 0 { return Err(std::io::Error::last_os_error().into()); }
        Ok(Lock(file))
    }
    fn read(&self, id: &str) -> Result<Job> {
        let path = self.root.join(format!("{id}.json"));
        let meta = fs::symlink_metadata(&path)?;
        ensure!(meta.is_file() && meta.len() <= MAX_FILE, "invalid job record");
        let job: Job = serde_json::from_slice(&fs::read(path)?)?;
        ensure!(job.id == id, "job identity mismatch");
        Ok(job)
    }
    fn write(&self, job: &Job, create: bool) -> Result<()> {
        let bytes = serde_json::to_vec(job)?;
        ensure!(bytes.len() as u64 <= MAX_FILE, "job record too large");
        let mut random=[0;16]; getrandom::fill(&mut random)?;
        let tmp = self.root.join(format!(".{}.tmp", data_encoding::HEXLOWER.encode(&random)));
        let result = (|| -> Result<()> {
            let mut file=OpenOptions::new().write(true).create_new(true).mode(0o600).custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC).open(&tmp)?;
            file.write_all(&bytes)?; file.sync_all()?;
            let dest=self.root.join(format!("{}.json", job.id));
            if create { fs::hard_link(&tmp, &dest)?; fs::remove_file(&tmp)?; } else { fs::rename(&tmp, &dest)?; }
            File::open(&self.root)?.sync_all()?;
            Ok(())
        })();
        if result.is_err() { let _ = fs::remove_file(tmp); }
        result
    }
    pub fn create(&self, job: &Job) -> Result<()> { let _lock=self.lock(&job.id)?; self.write(job, true) }
    pub fn load(&self, owner: &str, id: &str) -> Result<Job> {
        let _lock=self.lock(id)?; let job=self.read(id)?;
        ensure!(job.owner == owner, "job access denied"); Ok(job)
    }
    pub fn update(&self, owner: &str, id: &str, event: Event) -> Result<Job> {
        let _lock=self.lock(id)?; let job=self.read(id)?;
        if job.owner != owner { bail!("job access denied"); }
        let next=apply(job, event)?; self.write(&next, false)?; Ok(next)
    }
    fn stage_records(&self) -> Result<Vec<StageRecord>> {
        let path=self.root.join(".stage-history.json");
        let meta=match fs::symlink_metadata(&path) { Ok(m)=>m, Err(e) if e.kind()==std::io::ErrorKind::NotFound=>return Ok(vec![]), Err(e)=>return Err(e.into()) };
        ensure!(meta.is_file() && meta.len() <= 16 * 1024 * 1024, "invalid stage history");
        let records:Vec<StageRecord>=serde_json::from_slice(&fs::read(path)?)?;
        ensure!(records.len() <= 10_000, "stage history too large");
        Ok(records)
    }
    pub fn history(&self) -> Result<crate::progress_priors::History> {
        let _lock=self.lock_file(".stage-history.lock")?;
        let mut history=crate::progress_priors::History::default();
        for record in self.stage_records()? { history=crate::progress_priors::observe(history,record.key,record.duration_ms)?; }
        Ok(history)
    }
    /// Record one actual winning attempt duration; duplicate observations are idempotent.
    pub fn record_execution(&self, owner:&str, id:&str, node:&str, revision:&str) -> Result<()> {
        let _job_lock=self.lock(id)?;
        let job=self.read(id)?;
        ensure!(job.owner == owner && job.status == Status::Succeeded, "completed job required");
        let winner=job.winner.context("winning attempt missing")?;
        let done=job.events.iter().find(|e|e.attempt==winner && e.phase=="done").context("completion event missing")?;
        let start=job.events.iter().find(|e|e.attempt==winner && e.epoch==done.epoch && e.phase=="running").context("start event missing")?;
        let duration_ms=done.at_ms.checked_sub(start.at_ms).context("non-monotonic observation")?;
        let key=crate::progress_priors::Key { node:node.into(), class:job.operation, revision:revision.into(), stage:"execution".into() };
        crate::progress_priors::observe(crate::progress_priors::History::default(),key.clone(),duration_ms)?;
        let _history_lock=self.lock_file(".stage-history.lock")?;
        let mut records=self.stage_records()?;
        if let Some(record)=records.iter().find(|r|r.job_id==id) {
            ensure!(record.key == key && record.duration_ms == duration_ms, "conflicting stage observation");
            return Ok(());
        }
        if records.len()==10_000 { records.remove(0); }
        records.push(StageRecord { job_id:id.into(), key, duration_ms });
        let mut random=[0;16]; getrandom::fill(&mut random)?;
        let tmp=self.root.join(format!(".{}.tmp",data_encoding::HEXLOWER.encode(&random)));
        let result=(||->Result<()> {
            let mut file=OpenOptions::new().write(true).create_new(true).mode(0o600).custom_flags(libc::O_NOFOLLOW|libc::O_CLOEXEC).open(&tmp)?;
            file.write_all(&serde_json::to_vec(&records)?)?; file.sync_all()?;
            fs::rename(&tmp,self.root.join(".stage-history.json"))?;
            File::open(&self.root)?.sync_all()?; Ok(())
        })();
        if result.is_err() { let _=fs::remove_file(tmp); }
        result
    }
    /// Call once after acquiring the exclusive daemon lock; never re-executes work.
    pub fn recover_unreconciled(&self, now_ms:u64) -> Result<usize> {
        let mut count=0;
        for entry in fs::read_dir(&self.root)? {
            let entry=entry?;
            let name=entry.file_name(); let name=name.to_string_lossy();
            if name.starts_with('.') { continue; }
            let Some(id)=name.strip_suffix(".json") else { continue; };
            ensure!(valid_id(id), "invalid job record name");
            let _lock=self.lock(id)?;
            let job=self.read(id)?;
            if matches!(job.status,Status::Queued|Status::Running) {
                let next=apply(job,Event::Recovered { at_ms:now_ms })?;
                self.write(&next,false)?; count+=1;
            }
        }
        Ok(count)
    }
}
