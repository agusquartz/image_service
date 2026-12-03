//! Durable, single-Core job storage and in-process dispatch.
//!
//! SQLite is the source of truth. The in-memory dispatcher only claims a
//! bounded number of jobs and relies on leases to recover work after a crash.

mod runtime;
mod store;

use futures_util::FutureExt;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::HashMap,
    error::Error,
    fmt,
    future::Future,
    panic::AssertUnwindSafe,
    path::Path,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{RwLock, watch},
    task::JoinSet,
    time,
};
use uuid::Uuid;

const SCHEMA_VERSION: i64 = 1;
const MAX_ERROR_LENGTH: usize = 2048;
const MAX_JOB_NAME_LENGTH: usize = 100;
const MAX_BACKOFF_SECONDS: u64 = 3600;
const PRUNE_INTERVAL: Duration = Duration::from_secs(3600);

#[derive(Debug)]
pub struct JobError(String);

impl JobError {
    fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for JobError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl Error for JobError {}

impl From<rusqlite::Error> for JobError {
    fn from(error: rusqlite::Error) -> Self {
        Self(error.to_string())
    }
}

impl From<serde_json::Error> for JobError {
    fn from(error: serde_json::Error) -> Self {
        Self(error.to_string())
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Pending,
    Running,
    RetryWait,
    Succeeded,
    Failed,
    Cancelled,
}

impl JobStatus {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::RetryWait => "retry_wait",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    fn parse(value: &str) -> Result<Self, JobError> {
        match value {
            "pending" => Ok(Self::Pending),
            "running" => Ok(Self::Running),
            "retry_wait" => Ok(Self::RetryWait),
            "succeeded" => Ok(Self::Succeeded),
            "failed" => Ok(Self::Failed),
            "cancelled" => Ok(Self::Cancelled),
            _ => Err(JobError::new(format!(
                "Unknown persisted job state: {value}"
            ))),
        }
    }
}

#[derive(Clone, Debug)]
pub struct NewJob {
    pub queue: String,
    pub kind: String,
    pub payload: Value,
    pub policy_snapshot: Value,
    pub dedupe_key: Option<String>,
    pub dependencies: Vec<String>,
    /// Higher values are selected first. Equal-priority jobs age in the queue.
    pub priority: i32,
    pub max_attempts: u32,
    pub run_after: Option<SystemTime>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TargetJobMode {
    CreateOnly,
    Supersede,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TargetEnqueueResult {
    Enqueued {
        id: String,
        superseded_stage_id: Option<String>,
        superseded_was_running: bool,
    },
    ActiveConflict(String),
    ExistingIdempotent(String),
    IdempotencyConflict,
    CapacityExceeded,
}

#[derive(Clone, Debug)]
pub struct IntervalSchedule {
    pub id: String,
    pub queue: String,
    pub kind: String,
    pub payload: Value,
    pub policy_snapshot: Value,
    pub priority: i32,
    pub max_attempts: u32,
    pub interval: Duration,
    pub run_immediately: bool,
}

impl NewJob {
    pub fn system(queue: impl Into<String>, kind: impl Into<String>, payload: Value) -> Self {
        Self {
            queue: queue.into(),
            kind: kind.into(),
            payload,
            policy_snapshot: Value::Null,
            dedupe_key: None,
            dependencies: Vec::new(),
            priority: 0,
            max_attempts: 5,
            run_after: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct JobRecord {
    pub id: String,
    pub queue: String,
    pub kind: String,
    pub parent_id: Option<String>,
    pub dedupe_key: Option<String>,
    pub payload: Value,
    pub policy_snapshot: Value,
    pub status: JobStatus,
    pub priority: i32,
    pub attempts: u32,
    pub max_attempts: u32,
    pub lease_owner: Option<String>,
    pub lease_until: Option<SystemTime>,
    pub run_after: SystemTime,
    pub progress: Value,
    pub result: Option<Value>,
    pub last_error: Option<String>,
    pub cancel_requested: bool,
    pub created_at: SystemTime,
    pub updated_at: SystemTime,
}

#[derive(Clone)]
pub struct JobStore {
    connection: Arc<Mutex<Connection>>,
}

impl fmt::Debug for JobStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("JobStore").finish_non_exhaustive()
    }
}

#[derive(Clone, Debug)]
pub struct SchedulerConfig {
    pub concurrency: usize,
    pub idle_seconds: u64,
    pub poll_interval: Duration,
    pub lease_duration: Duration,
    pub daily_utc_window: Option<DailyUtcWindow>,
    pub retention_days: u64,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            concurrency: 1,
            idle_seconds: 30,
            poll_interval: Duration::from_secs(1),
            lease_duration: Duration::from_secs(60),
            daily_utc_window: None,
            retention_days: 30,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DailyUtcWindow {
    start_minute: u16,
    end_minute: u16,
}

impl DailyUtcWindow {
    pub fn parse(value: &str) -> Result<Self, JobError> {
        let (start, end) = value
            .split_once('-')
            .ok_or_else(|| JobError::new("UTC background window must use HH:MM-HH:MM"))?;
        let start_minute = parse_minute(start)?;
        let end_minute = parse_minute(end)?;
        if start_minute == end_minute {
            return Err(JobError::new(
                "UTC background window cannot have equal endpoints",
            ));
        }
        Ok(Self {
            start_minute,
            end_minute,
        })
    }

    pub fn is_open_at(self, now: SystemTime) -> bool {
        let seconds = now.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() % 86_400;
        let minute = (seconds / 60) as u16;
        if self.start_minute < self.end_minute {
            (self.start_minute..self.end_minute).contains(&minute)
        } else {
            minute >= self.start_minute || minute < self.end_minute
        }
    }
}

fn parse_minute(value: &str) -> Result<u16, JobError> {
    let (hours, minutes) = value
        .split_once(':')
        .ok_or_else(|| JobError::new("UTC background window must use HH:MM-HH:MM"))?;
    if hours.len() != 2 || minutes.len() != 2 {
        return Err(JobError::new("UTC background window must use HH:MM-HH:MM"));
    }
    let hours = hours
        .parse::<u16>()
        .map_err(|_| JobError::new("invalid hour in UTC background window"))?;
    let minutes = minutes
        .parse::<u16>()
        .map_err(|_| JobError::new("invalid minute in UTC background window"))?;
    if hours > 23 || minutes > 59 {
        return Err(JobError::new("UTC background window time is out of range"));
    }
    Ok(hours * 60 + minutes)
}

#[derive(Debug)]
pub struct ActivityTracker {
    active_requests: AtomicUsize,
    last_activity_ms: AtomicU64,
}

impl Default for ActivityTracker {
    fn default() -> Self {
        Self {
            active_requests: AtomicUsize::new(0),
            last_activity_ms: AtomicU64::new(now_ms().max(0) as u64),
        }
    }
}

impl ActivityTracker {
    pub fn enter(self: &Arc<Self>) -> ActivityGuard {
        self.active_requests.fetch_add(1, Ordering::AcqRel);
        self.touch();
        ActivityGuard {
            tracker: self.clone(),
        }
    }

    pub fn is_idle_for(&self, duration: Duration) -> bool {
        if self.active_requests.load(Ordering::Acquire) != 0 {
            return false;
        }
        let last = self.last_activity_ms.load(Ordering::Acquire);
        (now_ms().max(0) as u64).saturating_sub(last) >= duration.as_millis() as u64
    }

    fn touch(&self) {
        self.last_activity_ms
            .store(now_ms().max(0) as u64, Ordering::Release);
    }
}

pub struct ActivityGuard {
    tracker: Arc<ActivityTracker>,
}

impl Drop for ActivityGuard {
    fn drop(&mut self) {
        self.tracker.touch();
        self.tracker.active_requests.fetch_sub(1, Ordering::AcqRel);
    }
}

pub enum JobOutcome {
    Succeeded(Value),
    /// Release the scheduler slot and retry a workflow stage without recording
    /// a failure or consuming the retry budget.
    Reschedule {
        delay: Duration,
    },
    Failed {
        message: String,
        retryable: bool,
    },
}

pub type JobFuture<'a> = Pin<Box<dyn Future<Output = JobOutcome> + Send + 'a>>;

pub trait JobHandler: Send + Sync + 'static {
    fn execute<'a>(&'a self, context: JobContext) -> JobFuture<'a>;

    fn after_terminal<'a>(
        &'a self,
        _job: &'a JobRecord,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async {})
    }

    /// Whether jobs of this kind may run while foreground HTTP requests are
    /// active. The default keeps maintenance work behind the idle gate.
    fn run_during_foreground_activity(&self) -> bool {
        false
    }
}

#[derive(Clone)]
pub struct JobContext {
    pub job: JobRecord,
    owner: String,
    store: JobStore,
    cancellation: watch::Receiver<bool>,
}

impl JobContext {
    pub async fn checkpoint(&self, progress: Value) -> Result<(), JobError> {
        self.store
            .checkpoint(self.job.id.clone(), self.owner.clone(), progress)
            .await
    }

    pub fn cancellation_requested(&self) -> bool {
        *self.cancellation.borrow()
    }

    pub async fn cancelled(&mut self) -> Result<(), watch::error::RecvError> {
        while !*self.cancellation.borrow() {
            self.cancellation.changed().await?;
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct JobScheduler {
    store: JobStore,
    config: SchedulerConfig,
    handlers: Arc<RwLock<HashMap<String, Arc<dyn JobHandler>>>>,
    last_prune_ms: Arc<AtomicU64>,
}

impl fmt::Debug for JobScheduler {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JobScheduler")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

pub struct JobRuntime {
    stop: watch::Sender<bool>,
    tasks: JoinSet<()>,
}

fn migrate(connection: &mut Connection) -> Result<(), JobError> {
    let version: i64 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version > SCHEMA_VERSION {
        return Err(JobError::new(format!(
            "jobs database schema version {version} is newer than this binary supports"
        )));
    }
    if version == SCHEMA_VERSION {
        return Ok(());
    }
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    transaction.execute_batch(
        "CREATE TABLE jobs (
            id TEXT PRIMARY KEY NOT NULL,
            queue TEXT NOT NULL,
            kind TEXT NOT NULL,
            parent_id TEXT REFERENCES jobs(id),
            dedupe_key TEXT,
            payload_json TEXT NOT NULL,
            policy_json TEXT NOT NULL,
            state TEXT NOT NULL CHECK(state IN ('pending','running','retry_wait','succeeded','failed','cancelled')),
            priority INTEGER NOT NULL DEFAULT 0,
            attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0),
            max_attempts INTEGER NOT NULL CHECK(max_attempts BETWEEN 1 AND 100),
            lease_owner TEXT,
            lease_until_ms INTEGER,
            run_after_ms INTEGER NOT NULL,
            progress_json TEXT NOT NULL DEFAULT '{}',
            result_json TEXT,
            last_error TEXT,
            cancel_requested INTEGER NOT NULL DEFAULT 0 CHECK(cancel_requested IN (0,1)),
            created_at_ms INTEGER NOT NULL,
            updated_at_ms INTEGER NOT NULL,
            started_at_ms INTEGER,
            finished_at_ms INTEGER
        );
        CREATE INDEX jobs_claim_idx ON jobs(state, run_after_ms, priority DESC, created_at_ms);
        CREATE INDEX jobs_queue_idx ON jobs(queue, state, created_at_ms DESC);
        CREATE UNIQUE INDEX jobs_active_dedupe_idx ON jobs(dedupe_key)
            WHERE dedupe_key IS NOT NULL AND state IN ('pending','running','retry_wait');
        CREATE TABLE job_dependencies (
            job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
            depends_on_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
            PRIMARY KEY(job_id, depends_on_id),
            CHECK(job_id <> depends_on_id)
        );
        CREATE INDEX job_dependencies_parent_idx ON job_dependencies(depends_on_id);
        CREATE TABLE job_events (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
            event TEXT NOT NULL,
            occurred_at_ms INTEGER NOT NULL,
            detail_json TEXT NOT NULL DEFAULT '{}'
        );
        CREATE INDEX job_events_job_idx ON job_events(job_id, sequence);
        CREATE TABLE job_schedules (
            id TEXT PRIMARY KEY NOT NULL,
            queue TEXT NOT NULL,
            kind TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            policy_json TEXT NOT NULL,
            priority INTEGER NOT NULL DEFAULT 0,
            max_attempts INTEGER NOT NULL CHECK(max_attempts BETWEEN 1 AND 100),
            interval_ms INTEGER NOT NULL CHECK(interval_ms > 0),
            next_run_ms INTEGER NOT NULL,
            enabled INTEGER NOT NULL DEFAULT 1 CHECK(enabled IN (0,1)),
            updated_at_ms INTEGER NOT NULL
        );
        PRAGMA user_version = 1;",
    )?;
    transaction.commit()?;
    Ok(())
}

fn row_to_job(row: &rusqlite::Row<'_>) -> rusqlite::Result<JobRecord> {
    let payload: String = row.get(5)?;
    let policy: String = row.get(6)?;
    let state: String = row.get(7)?;
    let lease_until: Option<i64> = row.get(12)?;
    let progress: String = row.get(14)?;
    let result: Option<String> = row.get(15)?;
    Ok(JobRecord {
        id: row.get(0)?,
        queue: row.get(1)?,
        kind: row.get(2)?,
        parent_id: row.get(3)?,
        dedupe_key: row.get(4)?,
        payload: serde_json::from_str(&payload).map_err(to_sql_conversion_error)?,
        policy_snapshot: serde_json::from_str(&policy).map_err(to_sql_conversion_error)?,
        status: JobStatus::parse(&state).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                0,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })?,
        priority: row.get(8)?,
        attempts: row.get(9)?,
        max_attempts: row.get(10)?,
        lease_owner: row.get(11)?,
        lease_until: lease_until.map(ms_system_time),
        run_after: ms_system_time(row.get(13)?),
        progress: serde_json::from_str(&progress).map_err(to_sql_conversion_error)?,
        result: result
            .map(|json| serde_json::from_str(&json).map_err(to_sql_conversion_error))
            .transpose()?,
        last_error: row.get(16)?,
        cancel_requested: row.get(17)?,
        created_at: ms_system_time(row.get(18)?),
        updated_at: ms_system_time(row.get(19)?),
    })
}

fn to_sql_conversion_error(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
}

fn validate_job_name(name: &str, value: &str) -> Result<(), JobError> {
    if value.is_empty()
        || value.len() > MAX_JOB_NAME_LENGTH
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        return Err(JobError::new(format!(
            "{name} must be 1..={MAX_JOB_NAME_LENGTH} ASCII letters, numbers, '.', '_' or '-'",
        )));
    }
    Ok(())
}

async fn run_blocking<T, F>(connection: Arc<Mutex<Connection>>, operation: F) -> Result<T, JobError>
where
    T: Send + 'static,
    F: FnOnce(&mut Connection) -> Result<T, JobError> + Send + 'static,
{
    tokio::task::spawn_blocking(move || {
        let mut connection = connection
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        operation(&mut connection)
    })
    .await
    .map_err(|error| JobError::new(format!("jobs database task failed: {error}")))?
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

fn system_time_ms(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

fn ms_system_time(milliseconds: i64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(milliseconds.max(0) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::AtomicBool;

    fn new_test_job(kind: &str) -> NewJob {
        NewJob::system("audit", kind, serde_json::json!({"scope": "test"}))
    }

    fn lease_owner(job: &JobRecord) -> String {
        job.lease_owner
            .clone()
            .expect("claimed job has a lease token")
    }

    fn temporary_database() -> (tempfile::TempDir, PathBuf) {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("jobs.sqlite3");
        (directory, path)
    }

    #[tokio::test]
    async fn queued_jobs_survive_database_reopen() {
        let (_directory, path) = temporary_database();
        let store = JobStore::open(&path).expect("open job store");
        let id = store
            .enqueue(new_test_job("storage.audit"))
            .await
            .expect("enqueue job");
        drop(store);

        let reopened = JobStore::open(&path).expect("reopen job store");
        let job = reopened
            .get(id)
            .await
            .expect("load job")
            .expect("job exists");
        assert_eq!(job.status, JobStatus::Pending);
        assert_eq!(job.queue, "audit");
        assert_eq!(job.kind, "storage.audit");
        assert_eq!(job.payload["scope"], "test");
    }

    #[tokio::test]
    async fn active_dedupe_key_returns_existing_job() {
        let (_directory, path) = temporary_database();
        let store = JobStore::open(path).expect("open job store");
        let mut first = new_test_job("storage.audit");
        first.dedupe_key = Some("audit:products".to_string());
        let first_id = store.enqueue(first).await.expect("enqueue first job");

        let mut duplicate = new_test_job("storage.audit");
        duplicate.dedupe_key = Some("audit:products".to_string());
        let duplicate_id = store
            .enqueue(duplicate)
            .await
            .expect("enqueue duplicate job");

        assert_eq!(first_id, duplicate_id);
        assert_eq!(
            store
                .list(Some("audit".to_string()), None, 10)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn dependencies_block_claim_until_parent_succeeds() {
        let (_directory, path) = temporary_database();
        let store = JobStore::open(path).expect("open job store");
        let parent_id = store
            .enqueue(new_test_job("storage.inventory"))
            .await
            .expect("enqueue parent");
        let mut child = new_test_job("storage.audit");
        child.dependencies.push(parent_id.clone());
        let child_id = store.enqueue(child).await.expect("enqueue child");

        let parent = store
            .claim(
                "worker-1".to_string(),
                vec!["storage.inventory".to_string(), "storage.audit".to_string()],
                Duration::from_secs(30),
            )
            .await
            .expect("claim parent")
            .expect("parent is ready");
        assert_eq!(parent.id, parent_id);
        assert!(
            store
                .claim(
                    "worker-1".to_string(),
                    vec!["storage.inventory".to_string(), "storage.audit".to_string()],
                    Duration::from_secs(30),
                )
                .await
                .expect("child remains blocked")
                .is_none()
        );

        assert!(
            store
                .finish(parent.id.clone(), lease_owner(&parent), Value::Null)
                .await
                .unwrap()
        );
        let child = store
            .claim(
                "worker-1".to_string(),
                vec!["storage.audit".to_string()],
                Duration::from_secs(30),
            )
            .await
            .expect("claim child")
            .expect("child is ready");
        assert_eq!(child.id, child_id);
    }

    #[tokio::test]
    async fn rescheduled_workflow_releases_lease_without_failure_and_keeps_dedupe_history() {
        let (_directory, path) = temporary_database();
        let store = JobStore::open(path).expect("open job store");
        let mut job = new_test_job("image.workflow");
        job.dedupe_key = Some("image-publish-copy:root-1".into());
        let id = store.enqueue(job).await.expect("enqueue workflow");
        let claimed = store
            .claim(
                "worker-1".to_string(),
                vec!["image.workflow".to_string()],
                Duration::from_secs(30),
            )
            .await
            .unwrap()
            .unwrap();

        assert!(
            store
                .reschedule(id.clone(), lease_owner(&claimed), Duration::from_millis(10),)
                .await
                .unwrap()
        );
        let pending = store.get(id.clone()).await.unwrap().unwrap();
        assert_eq!(pending.status, JobStatus::Pending);
        assert_eq!(pending.attempts, claimed.attempts);
        assert!(pending.lease_owner.is_none());
        assert!(pending.last_error.is_none());

        {
            let connection = store
                .connection
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            connection
                .execute("UPDATE jobs SET run_after_ms = 0 WHERE id = ?1", [&id])
                .unwrap();
        }
        let reclaimed = store
            .claim(
                "worker-2".to_string(),
                vec!["image.workflow".to_string()],
                Duration::from_secs(30),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reclaimed.id, id);
        store
            .finish(id.clone(), lease_owner(&reclaimed), Value::Null)
            .await
            .unwrap();
        assert_eq!(
            store
                .get_by_dedupe_key("image-publish-copy:root-1".into())
                .await
                .unwrap()
                .unwrap()
                .id,
            id
        );
    }

    #[tokio::test]
    async fn retryable_failure_can_be_reclaimed_and_terminal_failure_is_recorded() {
        let (_directory, path) = temporary_database();
        let store = JobStore::open(path).expect("open job store");
        let id = store
            .enqueue(new_test_job("storage.audit"))
            .await
            .expect("enqueue job");
        let first = store
            .claim(
                "worker-1".to_string(),
                vec!["storage.audit".to_string()],
                Duration::from_secs(30),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.attempts, 1);
        assert_eq!(
            store
                .fail(
                    id.clone(),
                    lease_owner(&first),
                    "temporary storage error".to_string(),
                    true,
                )
                .await
                .unwrap(),
            Some(JobStatus::RetryWait)
        );
        {
            let connection = store
                .connection
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            connection
                .execute("UPDATE jobs SET run_after_ms = 0 WHERE id = ?1", [&id])
                .unwrap();
        }
        let second = store
            .claim(
                "worker-2".to_string(),
                vec!["storage.audit".to_string()],
                Duration::from_secs(30),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second.attempts, 2);
        assert_eq!(
            store
                .fail(
                    id.clone(),
                    lease_owner(&second),
                    "permanent error".to_string(),
                    false,
                )
                .await
                .unwrap(),
            Some(JobStatus::Failed)
        );
        assert_eq!(
            store.get(id).await.unwrap().unwrap().status,
            JobStatus::Failed
        );
    }

    #[tokio::test]
    async fn expired_lease_is_recovered_with_a_new_attempt() {
        let (_directory, path) = temporary_database();
        let store = JobStore::open(path).expect("open job store");
        let id = store
            .enqueue(new_test_job("storage.audit"))
            .await
            .expect("enqueue job");
        let first = store
            .claim(
                "worker-1".to_string(),
                vec!["storage.audit".to_string()],
                Duration::from_secs(30),
            )
            .await
            .unwrap()
            .unwrap();
        {
            let connection = store
                .connection
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            connection
                .execute("UPDATE jobs SET lease_until_ms = 0 WHERE id = ?1", [&id])
                .unwrap();
        }
        let stale_owner = lease_owner(&first);
        let recovered = store
            .claim(
                "worker-1".to_string(),
                vec!["storage.audit".to_string()],
                Duration::from_secs(30),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recovered.id, first.id);
        assert_eq!(recovered.attempts, 2);
        assert!(
            recovered
                .lease_owner
                .as_deref()
                .is_some_and(|owner| owner.starts_with("worker-1:"))
        );
        assert_ne!(lease_owner(&recovered), stale_owner);
        assert!(
            !store
                .finish(first.id.clone(), stale_owner, Value::Null)
                .await
                .unwrap()
        );
        assert!(
            store
                .finish(first.id, lease_owner(&recovered), Value::Null)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn due_interval_schedule_materializes_once_while_job_is_active() {
        let (_directory, path) = temporary_database();
        let store = JobStore::open(path).expect("open job store");
        store
            .register_interval_schedule(IntervalSchedule {
                id: "inventory-products".to_string(),
                queue: "inventory".to_string(),
                kind: "storage.inventory".to_string(),
                payload: serde_json::json!({"namespace": "products"}),
                policy_snapshot: Value::Null,
                priority: 0,
                max_attempts: 3,
                interval: Duration::from_secs(60),
                run_immediately: true,
            })
            .await
            .expect("register schedule");

        assert_eq!(store.materialize_due_schedules().await.unwrap(), 1);
        assert_eq!(store.materialize_due_schedules().await.unwrap(), 0);
        assert_eq!(
            store
                .list(Some("inventory".to_string()), Some(JobStatus::Pending), 10)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    struct CheckpointHandler(Arc<AtomicUsize>);

    impl JobHandler for CheckpointHandler {
        fn execute<'a>(&'a self, context: JobContext) -> JobFuture<'a> {
            Box::pin(async move {
                let executions = self.0.fetch_add(1, Ordering::AcqRel) + 1;
                context
                    .checkpoint(serde_json::json!({"visited": executions}))
                    .await
                    .expect("checkpoint should persist");
                JobOutcome::Succeeded(serde_json::json!({"completed": true}))
            })
        }
    }

    #[tokio::test]
    async fn dispatcher_waits_for_foreground_activity_then_persists_result() {
        let (_directory, path) = temporary_database();
        let scheduler = JobScheduler::open(
            path,
            SchedulerConfig {
                concurrency: 1,
                idle_seconds: 0,
                poll_interval: Duration::from_millis(10),
                lease_duration: Duration::from_secs(3),
                daily_utc_window: None,
                retention_days: 30,
            },
        )
        .expect("open scheduler");
        let execution_count = Arc::new(AtomicUsize::new(0));
        scheduler
            .register_handler(
                "storage.audit",
                Arc::new(CheckpointHandler(execution_count.clone())),
            )
            .await
            .expect("register handler");
        let store = scheduler.store();
        let id = store
            .enqueue(new_test_job("storage.audit"))
            .await
            .expect("enqueue job");
        let activity = Arc::new(ActivityTracker::default());
        let foreground_request = activity.enter();
        let ready = Arc::new(AtomicBool::new(true));
        let runtime = scheduler.start(activity, ready);

        time::sleep(Duration::from_millis(50)).await;
        assert_eq!(execution_count.load(Ordering::Acquire), 0);
        drop(foreground_request);

        let completed = time::timeout(Duration::from_secs(3), async {
            loop {
                if let Some(job) = store.get(id.clone()).await.unwrap()
                    && job.status == JobStatus::Succeeded
                {
                    break job;
                }
                time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("dispatcher should complete the job");
        assert_eq!(execution_count.load(Ordering::Acquire), 1);
        assert_eq!(completed.progress["visited"], 1);
        assert_eq!(completed.result.unwrap()["completed"], true);
        runtime.shutdown(Duration::from_secs(1)).await;
    }
}
