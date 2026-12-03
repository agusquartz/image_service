//! SQLite-backed durable job operations.

use super::*;

impl JobStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, JobError> {
        let path = path.as_ref();
        if path != Path::new(":memory:")
            && let Some(parent) = path.parent().filter(|path| !path.as_os_str().is_empty())
        {
            std::fs::create_dir_all(parent).map_err(|error| {
                JobError::new(format!("Could not create jobs database directory: {error}"))
            })?;
        }

        if path != Path::new(":memory:") {
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            options.open(path).map_err(|error| {
                JobError::new(format!("Could not create jobs database file: {error}"))
            })?;
        }

        let mut connection = Connection::open(path)?;
        #[cfg(unix)]
        if path != Path::new(":memory:") {
            use std::os::unix::fs::PermissionsExt;
            let permissions = std::fs::Permissions::from_mode(0o600);
            std::fs::set_permissions(path, permissions).map_err(|error| {
                JobError::new(format!(
                    "Could not restrict jobs database permissions: {error}"
                ))
            })?;
        }
        connection.busy_timeout(Duration::from_secs(5))?;
        connection.pragma_update(None, "foreign_keys", "ON")?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.pragma_update(None, "synchronous", "FULL")?;
        migrate(&mut connection)?;

        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
        })
    }

    pub async fn enqueue(&self, job: NewJob) -> Result<String, JobError> {
        validate_job_name("queue", &job.queue)?;
        validate_job_name("kind", &job.kind)?;
        if job.max_attempts == 0 || job.max_attempts > 100 {
            return Err(JobError::new("max_attempts must be between 1 and 100"));
        }
        if !(-100..=100).contains(&job.priority) {
            return Err(JobError::new("job priority must be between -100 and 100"));
        }
        if job.dependencies.len() > 256 {
            return Err(JobError::new(
                "a job cannot have more than 256 dependencies",
            ));
        }
        let payload = serde_json::to_string(&job.payload)?;
        let policy = serde_json::to_string(&job.policy_snapshot)?;
        let progress = "{}".to_string();
        let now = now_ms();
        let run_after = system_time_ms(job.run_after.unwrap_or_else(SystemTime::now));
        let connection = self.connection.clone();

        run_blocking(connection, move |connection| {
            let transaction = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            if let Some(dedupe_key) = job.dedupe_key.as_deref()
                && let Some(existing) = transaction
                    .query_row(
                        "SELECT id FROM jobs WHERE dedupe_key = ?1 AND state IN ('pending', 'running', 'retry_wait')",
                        [dedupe_key],
                        |row| row.get::<_, String>(0),
                    )
                    .optional()?
            {
                return Ok(existing);
            }

            for dependency in &job.dependencies {
                let exists = transaction.query_row(
                    "SELECT EXISTS(SELECT 1 FROM jobs WHERE id = ?1)",
                    [dependency],
                    |row| row.get::<_, bool>(0),
                )?;
                if !exists {
                    return Err(JobError::new(format!(
                        "job dependency does not exist: {dependency}"
                    )));
                }
            }

            let id = Uuid::new_v4().to_string();
            let parent_id = job.dependencies.first().cloned();
            transaction.execute(
                "INSERT INTO jobs (id, queue, kind, parent_id, dedupe_key, payload_json, policy_json, state, priority, attempts, max_attempts, run_after_ms, progress_json, created_at_ms, updated_at_ms) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'pending', ?8, 0, ?9, ?10, ?11, ?12, ?12)",
                params![
                    id,
                    job.queue,
                    job.kind,
                    parent_id,
                    job.dedupe_key,
                    payload,
                    policy,
                    job.priority,
                    job.max_attempts,
                    run_after,
                    progress,
                    now
                ],
            )?;
            for dependency in &job.dependencies {
                transaction.execute(
                    "INSERT INTO job_dependencies(job_id, depends_on_id) VALUES (?1, ?2)",
                    params![id, dependency],
                )?;
            }
            transaction.execute(
                "INSERT INTO job_events(job_id, event, occurred_at_ms, detail_json) VALUES (?1, 'enqueued', ?2, '{}')",
                params![id, now],
            )?;
            transaction.commit()?;
            Ok(id)
        })
        .await
    }

    /// Enqueues a job that owns one logical target. The active dedupe key is
    /// the target reservation: create-only jobs conflict, while replacement
    /// jobs cancel or fence the previous owner in the same SQLite transaction.
    pub async fn enqueue_targeted(
        &self,
        job: NewJob,
        mode: TargetJobMode,
        max_active_jobs: usize,
        max_active_bytes: u64,
        job_bytes: u64,
    ) -> Result<TargetEnqueueResult, JobError> {
        validate_job_name("queue", &job.queue)?;
        validate_job_name("kind", &job.kind)?;
        let dedupe_key = job
            .dedupe_key
            .clone()
            .ok_or_else(|| JobError::new("targeted jobs require a dedupe key"))?;
        if job.max_attempts == 0 || job.max_attempts > 100 {
            return Err(JobError::new("max_attempts must be between 1 and 100"));
        }
        let payload = serde_json::to_string(&job.payload)?;
        let idempotency_key = job
            .payload
            .get("idempotency_key")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned);
        let request_fingerprint = job
            .payload
            .get("request_fingerprint")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned);
        let policy = serde_json::to_string(&job.policy_snapshot)?;
        let progress = "{}".to_string();
        let now = now_ms();
        let run_after = system_time_ms(job.run_after.unwrap_or_else(SystemTime::now));
        let connection = self.connection.clone();

        run_blocking(connection, move |connection| {
            let transaction = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            if let Some(idempotency_key) = &idempotency_key {
                let existing: Option<(String, String)> = transaction
                    .query_row(
                        "SELECT id,payload_json FROM jobs WHERE json_extract(payload_json,'$.idempotency_key')=?1 ORDER BY created_at_ms DESC LIMIT 1",
                        [idempotency_key],
                        |row| Ok((row.get(0)?,row.get(1)?)),
                    )
                    .optional()?;
                if let Some((id, existing_payload)) = existing {
                    let existing_fingerprint = serde_json::from_str::<serde_json::Value>(&existing_payload)
                        .ok()
                        .and_then(|payload| payload.get("request_fingerprint")?.as_str().map(str::to_owned));
                    if existing_fingerprint == request_fingerprint {
                        return Ok(TargetEnqueueResult::ExistingIdempotent(id));
                    }
                    return Ok(TargetEnqueueResult::IdempotencyConflict);
                }
            }
            let active: Option<(String, String, String)> = transaction
                .query_row(
                    "SELECT id, state, payload_json FROM jobs WHERE dedupe_key = ?1 AND state IN ('pending','running','retry_wait')",
                    [&dedupe_key],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?;
            let mut superseded_stage_id = None;
            let mut superseded_was_running = false;
            if let Some((active_id, active_state, active_payload)) = &active {
                if mode == TargetJobMode::CreateOnly {
                    return Ok(TargetEnqueueResult::ActiveConflict(active_id.clone()));
                }
                superseded_stage_id = serde_json::from_str::<serde_json::Value>(active_payload)
                    .ok()
                    .and_then(|payload| payload.get("stage_id")?.as_str().map(str::to_owned));
                if active_state == "running" {
                    superseded_was_running = true;
                    let fenced_key = format!("{dedupe_key}:superseded:{active_id}");
                    transaction.execute(
                        "UPDATE jobs SET dedupe_key=?2,cancel_requested=1,last_error='superseded by a newer target job',updated_at_ms=?3 WHERE id=?1",
                        params![active_id, fenced_key, now],
                    )?;
                    transaction.execute(
                        "INSERT INTO job_events(job_id,event,occurred_at_ms,detail_json) VALUES (?1,'superseded',?2,'{}')",
                        params![active_id, now],
                    )?;
                } else {
                    transaction.execute(
                        "UPDATE jobs SET state='cancelled',last_error='superseded by a newer target job',updated_at_ms=?2,finished_at_ms=?2 WHERE id=?1",
                        params![active_id, now],
                    )?;
                    transaction.execute(
                        "INSERT INTO job_events(job_id,event,occurred_at_ms,detail_json) VALUES (?1,'superseded',?2,'{}')",
                        params![active_id, now],
                    )?;
                }
            }

            let (active_count, active_bytes): (i64, i64) = transaction.query_row(
                "SELECT COUNT(*),COALESCE(SUM(CAST(json_extract(payload_json,'$.source_bytes') AS INTEGER)),0) FROM jobs WHERE queue=?1 AND state IN ('pending','running','retry_wait')",
                [&job.queue],
                |row| Ok((row.get(0)?,row.get(1)?)),
            )?;
            // A superseded pending job was marked cancelled above and is no
            // longer counted. A superseded running job remains active until
            // its handler observes cancellation and reaches a terminal state;
            // keep its source bytes in the capacity total during that window.
            let active_count = active_count.max(0) as usize;
            let active_bytes = active_bytes.max(0) as u64;
            if active_count >= max_active_jobs
                || active_bytes.saturating_add(job_bytes) > max_active_bytes
            {
                return Ok(TargetEnqueueResult::CapacityExceeded);
            }

            let id = Uuid::new_v4().to_string();
            let parent_id = job.dependencies.first().cloned();
            transaction.execute(
                "INSERT INTO jobs (id, queue, kind, parent_id, dedupe_key, payload_json, policy_json, state, priority, attempts, max_attempts, run_after_ms, progress_json, created_at_ms, updated_at_ms) VALUES (?1,?2,?3,?4,?5,?6,?7,'pending',?8,0,?9,?10,?11,?12,?12)",
                params![id,job.queue,job.kind,parent_id,dedupe_key,payload,policy,job.priority,job.max_attempts,run_after,progress,now],
            )?;
            transaction.execute(
                "INSERT INTO job_events(job_id,event,occurred_at_ms,detail_json) VALUES (?1,'enqueued',?2,'{}')",
                params![id,now],
            )?;
            transaction.commit()?;
            Ok(TargetEnqueueResult::Enqueued {
                id,
                superseded_stage_id,
                superseded_was_running,
            })
        })
        .await
    }

    pub async fn cancel_target(
        &self,
        dedupe_key: String,
    ) -> Result<Option<(String, bool)>, JobError> {
        let connection = self.connection.clone();
        run_blocking(connection, move |connection| {
            let transaction = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let active: Option<(String, String, String)> = transaction
                .query_row(
                    "SELECT id,state,payload_json FROM jobs WHERE dedupe_key=?1 AND state IN ('pending','running','retry_wait')",
                    [&dedupe_key],
                    |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
                )
                .optional()?;
            let mut cancelled_stage = None;
            if let Some((id,state,payload)) = active {
                let now = now_ms();
                let stage_id = serde_json::from_str::<serde_json::Value>(&payload)
                    .ok()
                    .and_then(|payload| payload.get("stage_id")?.as_str().map(str::to_owned));
                if state == "running" {
                    transaction.execute("UPDATE jobs SET dedupe_key=?2,cancel_requested=1,updated_at_ms=?3 WHERE id=?1", params![id,format!("{dedupe_key}:cancelled:{id}"),now])?;
                } else {
                    transaction.execute("UPDATE jobs SET state='cancelled',last_error='cancelled by a synchronous image mutation',updated_at_ms=?2,finished_at_ms=?2 WHERE id=?1",params![id,now])?;
                }
                transaction.execute("INSERT INTO job_events(job_id,event,occurred_at_ms,detail_json) VALUES (?1,'cancel_requested',?2,'{}')",params![id,now])?;
                cancelled_stage = stage_id.map(|stage| (stage, state == "running"));
            }
            transaction.commit()?;
            Ok(cancelled_stage)
        }).await
    }

    pub async fn cancellation_requested(&self, id: String) -> Result<bool, JobError> {
        let connection = self.connection.clone();
        run_blocking(connection, move |connection| {
            connection
                .query_row(
                    "SELECT cancel_requested FROM jobs WHERE id=?1",
                    [id],
                    |row| row.get(0),
                )
                .map_err(Into::into)
        })
        .await
    }

    pub async fn register_interval_schedule(
        &self,
        schedule: IntervalSchedule,
    ) -> Result<(), JobError> {
        validate_job_name("schedule id", &schedule.id)?;
        validate_job_name("queue", &schedule.queue)?;
        validate_job_name("kind", &schedule.kind)?;
        if schedule.interval < Duration::from_secs(1)
            || schedule.interval > Duration::from_secs(31 * 24 * 60 * 60)
        {
            return Err(JobError::new(
                "schedule interval must be between 1 second and 31 days",
            ));
        }
        if !(1..=100).contains(&schedule.max_attempts) {
            return Err(JobError::new("max_attempts must be between 1 and 100"));
        }
        if !(-100..=100).contains(&schedule.priority) {
            return Err(JobError::new("job priority must be between -100 and 100"));
        }
        let payload = serde_json::to_string(&schedule.payload)?;
        let policy = serde_json::to_string(&schedule.policy_snapshot)?;
        let interval_ms = schedule.interval.as_millis().min(i64::MAX as u128) as i64;
        let next_run = if schedule.run_immediately {
            now_ms()
        } else {
            now_ms().saturating_add(interval_ms)
        };
        let connection = self.connection.clone();
        run_blocking(connection, move |connection| {
            connection.execute(
                "INSERT INTO job_schedules (id, queue, kind, payload_json, policy_json, priority, max_attempts, interval_ms, next_run_ms, enabled, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 1, ?10) ON CONFLICT(id) DO UPDATE SET queue = excluded.queue, kind = excluded.kind, payload_json = excluded.payload_json, policy_json = excluded.policy_json, priority = excluded.priority, max_attempts = excluded.max_attempts, interval_ms = excluded.interval_ms, enabled = 1, updated_at_ms = excluded.updated_at_ms",
                params![
                    schedule.id,
                    schedule.queue,
                    schedule.kind,
                    payload,
                    policy,
                    schedule.priority,
                    schedule.max_attempts,
                    interval_ms,
                    next_run,
                    now_ms()
                ],
            )?;
            Ok(())
        })
        .await
    }

    pub(super) async fn materialize_due_schedules(&self) -> Result<usize, JobError> {
        let connection = self.connection.clone();
        run_blocking(connection, move |connection| {
            let transaction = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let now = now_ms();
            let mut statement = transaction.prepare(
                "SELECT id, queue, kind, payload_json, policy_json, priority, max_attempts, interval_ms FROM job_schedules WHERE enabled = 1 AND next_run_ms <= ?1 ORDER BY next_run_ms LIMIT 100",
            )?;
            let due = statement
                .query_map([now], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, i32>(5)?,
                        row.get::<_, u32>(6)?,
                        row.get::<_, i64>(7)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            drop(statement);

            let mut created = 0;
            for (id, queue, kind, payload, policy, priority, max_attempts, interval_ms) in due {
                let payload: Value = serde_json::from_str(&payload)?;
                let policy: Value = serde_json::from_str(&policy)?;
                let payload_json = serde_json::to_string(&payload)?;
                let policy_json = serde_json::to_string(&policy)?;
                let dedupe_key = format!("schedule:{id}");
                let already_active = transaction.query_row(
                    "SELECT EXISTS(SELECT 1 FROM jobs WHERE dedupe_key = ?1 AND state IN ('pending','running','retry_wait'))",
                    [&dedupe_key],
                    |row| row.get::<_, bool>(0),
                )?;
                if !already_active {
                    let job_id = Uuid::new_v4().to_string();
                    transaction.execute(
                        "INSERT INTO jobs (id, queue, kind, dedupe_key, payload_json, policy_json, state, priority, attempts, max_attempts, run_after_ms, progress_json, created_at_ms, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'pending', ?7, 0, ?8, ?9, '{}', ?9, ?9)",
                        params![job_id, queue, kind, dedupe_key, payload_json, policy_json, priority, max_attempts, now],
                    )?;
                    transaction.execute(
                        "INSERT INTO job_events(job_id, event, occurred_at_ms, detail_json) VALUES (?1, 'enqueued', ?2, json_object('schedule_id', ?3))",
                        params![job_id, now, id],
                    )?;
                    created += 1;
                }
                transaction.execute(
                    "UPDATE job_schedules SET next_run_ms = ?2, updated_at_ms = ?2 WHERE id = ?1",
                    params![id, now.saturating_add(interval_ms)],
                )?;
            }
            transaction.commit()?;
            Ok(created)
        })
        .await
    }

    pub async fn get(&self, id: impl Into<String>) -> Result<Option<JobRecord>, JobError> {
        let id = id.into();
        let connection = self.connection.clone();
        run_blocking(connection, move |connection| {
            connection
                .query_row(
                    "SELECT id, queue, kind, parent_id, dedupe_key, payload_json, policy_json, state, priority, attempts, max_attempts, lease_owner, lease_until_ms, run_after_ms, progress_json, result_json, last_error, cancel_requested, created_at_ms, updated_at_ms FROM jobs WHERE id = ?1",
                    [id],
                    row_to_job,
                )
                .optional()
                .map_err(Into::into)
        })
        .await
    }

    pub async fn get_active_by_dedupe_key(
        &self,
        dedupe_key: String,
    ) -> Result<Option<JobRecord>, JobError> {
        let connection = self.connection.clone();
        run_blocking(connection, move |connection| {
            connection
                .query_row(
                    "SELECT id, queue, kind, parent_id, dedupe_key, payload_json, policy_json, state, priority, attempts, max_attempts, lease_owner, lease_until_ms, run_after_ms, progress_json, result_json, last_error, cancel_requested, created_at_ms, updated_at_ms FROM jobs WHERE dedupe_key=?1 AND state IN ('pending','running','retry_wait')",
                    [dedupe_key],
                    row_to_job,
                )
                .optional()
                .map_err(Into::into)
        })
        .await
    }

    /// Returns the most recently created job for a deduplication key,
    /// including terminal records. This lets durable workflow producers
    /// recover an already-completed child after a crash between enqueue and
    /// checkpoint.
    pub async fn get_by_dedupe_key(
        &self,
        dedupe_key: String,
    ) -> Result<Option<JobRecord>, JobError> {
        let connection = self.connection.clone();
        run_blocking(connection, move |connection| {
            connection
                .query_row(
                    "SELECT id, queue, kind, parent_id, dedupe_key, payload_json, policy_json, state, priority, attempts, max_attempts, lease_owner, lease_until_ms, run_after_ms, progress_json, result_json, last_error, cancel_requested, created_at_ms, updated_at_ms FROM jobs WHERE dedupe_key=?1 ORDER BY created_at_ms DESC LIMIT 1",
                    [dedupe_key],
                    row_to_job,
                )
                .optional()
                .map_err(Into::into)
        })
        .await
    }

    pub async fn get_by_idempotency_key(
        &self,
        idempotency_key: String,
    ) -> Result<Option<JobRecord>, JobError> {
        let connection = self.connection.clone();
        run_blocking(connection, move |connection| {
            connection
                .query_row(
                    "SELECT id, queue, kind, parent_id, dedupe_key, payload_json, policy_json, state, priority, attempts, max_attempts, lease_owner, lease_until_ms, run_after_ms, progress_json, result_json, last_error, cancel_requested, created_at_ms, updated_at_ms FROM jobs WHERE json_extract(payload_json,'$.idempotency_key')=?1 ORDER BY created_at_ms DESC LIMIT 1",
                    [idempotency_key],
                    row_to_job,
                )
                .optional()
                .map_err(Into::into)
        })
        .await
    }

    pub async fn list(
        &self,
        queue: Option<String>,
        status: Option<JobStatus>,
        limit: u32,
    ) -> Result<Vec<JobRecord>, JobError> {
        if !(1..=1000).contains(&limit) {
            return Err(JobError::new("job list limit must be between 1 and 1000"));
        }
        let connection = self.connection.clone();
        run_blocking(connection, move |connection| {
            let mut statement = connection.prepare(
                "SELECT id, queue, kind, parent_id, dedupe_key, payload_json, policy_json, state, priority, attempts, max_attempts, lease_owner, lease_until_ms, run_after_ms, progress_json, result_json, last_error, cancel_requested, created_at_ms, updated_at_ms FROM jobs WHERE (?1 IS NULL OR queue = ?1) AND (?2 IS NULL OR state = ?2) ORDER BY created_at_ms DESC LIMIT ?3",
            )?;
            let mut rows = statement.query(params![
                queue,
                status.as_ref().map(JobStatus::as_str),
                limit
            ])?;
            let mut jobs = Vec::new();
            while let Some(row) = rows.next()? {
                jobs.push(row_to_job(row)?);
            }
            Ok(jobs)
        })
        .await
    }

    pub async fn request_cancel(&self, id: impl Into<String>) -> Result<bool, JobError> {
        let id = id.into();
        let connection = self.connection.clone();
        run_blocking(connection, move |connection| {
            let transaction = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let now = now_ms();
            let changed = transaction.execute(
                "UPDATE jobs SET state = 'cancelled', updated_at_ms = ?2, finished_at_ms = ?2, lease_owner = NULL, lease_until_ms = NULL WHERE id = ?1 AND state IN ('pending', 'retry_wait')",
                params![id, now],
            )?;
            if changed > 0 {
                transaction.execute(
                    "INSERT INTO job_events(job_id, event, occurred_at_ms, detail_json) VALUES (?1, 'cancelled', ?2, '{}')",
                    params![id, now],
                )?;
                transaction.commit()?;
                return Ok(true);
            }
            let changed = transaction.execute(
                "UPDATE jobs SET cancel_requested = 1, updated_at_ms = ?2 WHERE id = ?1 AND state = 'running'",
                params![id, now],
            )?;
            if changed > 0 {
                transaction.execute(
                    "INSERT INTO job_events(job_id, event, occurred_at_ms, detail_json) VALUES (?1, 'cancel_requested', ?2, '{}')",
                    params![id, now],
                )?;
            }
            transaction.commit()?;
            Ok(changed > 0)
        })
        .await
    }

    pub(super) async fn prune_terminal(&self, retention_days: u64) -> Result<usize, JobError> {
        let connection = self.connection.clone();
        run_blocking(connection, move |connection| {
            let retention_ms = retention_days
                .saturating_mul(86_400_000)
                .min(i64::MAX as u64) as i64;
            let cutoff = now_ms().saturating_sub(retention_ms);
            connection
                .execute(
                    "DELETE FROM jobs WHERE state IN ('succeeded','failed','cancelled') AND finished_at_ms <= ?1 AND NOT EXISTS (SELECT 1 FROM job_dependencies d WHERE d.depends_on_id = jobs.id)",
                    [cutoff],
                )
                .map_err(Into::into)
        })
        .await
    }

    pub(super) async fn claim(
        &self,
        worker: String,
        kinds: Vec<String>,
        lease_duration: Duration,
    ) -> Result<Option<JobRecord>, JobError> {
        if kinds.is_empty() {
            return Ok(None);
        }
        // Keep the worker identity stable in events, but give each claim its
        // own lease token so a stale attempt cannot mutate a later claim from
        // the same worker lane.
        let lease_owner = format!("{worker}:{}", Uuid::new_v4());
        let connection = self.connection.clone();
        run_blocking(connection, move |connection| {
            let transaction = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let now = now_ms();
            transaction.execute(
                "INSERT INTO job_events(job_id, event, occurred_at_ms, detail_json) SELECT id, 'lease_expired', ?1, json_object('retryable', attempts < max_attempts) FROM jobs WHERE state = 'running' AND lease_until_ms <= ?1",
                [now],
            )?;
            transaction.execute(
                "UPDATE jobs SET state = CASE WHEN attempts >= max_attempts THEN 'failed' ELSE 'retry_wait' END, run_after_ms = ?1, lease_owner = NULL, lease_until_ms = NULL, updated_at_ms = ?1, finished_at_ms = CASE WHEN attempts >= max_attempts THEN ?1 ELSE NULL END, last_error = 'worker lease expired' WHERE state = 'running' AND lease_until_ms <= ?1",
                [now],
            )?;
            transaction.execute(
                "UPDATE jobs SET state = 'cancelled', updated_at_ms = ?1, finished_at_ms = ?1, last_error = 'dependency did not succeed' WHERE state IN ('pending', 'retry_wait') AND EXISTS (SELECT 1 FROM job_dependencies d JOIN jobs parent ON parent.id = d.depends_on_id WHERE d.job_id = jobs.id AND parent.state IN ('failed', 'cancelled'))",
                [now],
            )?;

            let placeholders = vec!["?"; kinds.len()].join(", ");
            let query = format!(
                "SELECT j.id FROM jobs j WHERE j.kind IN ({placeholders}) AND j.state IN ('pending', 'retry_wait') AND j.run_after_ms <= ? AND NOT EXISTS (SELECT 1 FROM job_dependencies d JOIN jobs parent ON parent.id = d.depends_on_id WHERE d.job_id = j.id AND parent.state <> 'succeeded') ORDER BY (j.priority + MIN((? - j.created_at_ms) / 60000, 200)) DESC, j.created_at_ms ASC LIMIT 1"
            );
            let mut query_params: Vec<&dyn rusqlite::ToSql> =
                kinds.iter().map(|kind| kind as &dyn rusqlite::ToSql).collect();
            query_params.push(&now);
            query_params.push(&now);
            let id = transaction
                .query_row(&query, query_params.as_slice(), |row| row.get::<_, String>(0))
                .optional()?;
            let Some(id) = id else {
                transaction.commit()?;
                return Ok(None);
            };

            let lease_until = now.saturating_add(lease_duration.as_millis() as i64);
            transaction.execute(
                "UPDATE jobs SET state = 'running', attempts = attempts + 1, lease_owner = ?2, lease_until_ms = ?3, updated_at_ms = ?4, started_at_ms = COALESCE(started_at_ms, ?4), cancel_requested = 0 WHERE id = ?1",
                params![id, lease_owner, lease_until, now],
            )?;
            transaction.execute(
                "INSERT INTO job_events(job_id, event, occurred_at_ms, detail_json) VALUES (?1, 'claimed', ?2, json_object('worker', ?3))",
                params![id, now, worker],
            )?;
            let job = transaction.query_row(
                "SELECT id, queue, kind, parent_id, dedupe_key, payload_json, policy_json, state, priority, attempts, max_attempts, lease_owner, lease_until_ms, run_after_ms, progress_json, result_json, last_error, cancel_requested, created_at_ms, updated_at_ms FROM jobs WHERE id = ?1",
                [&id],
                row_to_job,
            )?;
            transaction.commit()?;
            Ok(Some(job))
        })
        .await
    }

    pub(super) async fn heartbeat(
        &self,
        id: String,
        owner: String,
        lease_duration: Duration,
    ) -> Result<Option<bool>, JobError> {
        let connection = self.connection.clone();
        run_blocking(connection, move |connection| {
            let now = now_ms();
            let until = now.saturating_add(lease_duration.as_millis() as i64);
            let changed = connection.execute(
                "UPDATE jobs SET lease_until_ms = ?3, updated_at_ms = ?4 WHERE id = ?1 AND state = 'running' AND lease_owner = ?2",
                params![id, owner, until, now],
            )?;
            if changed == 0 {
                return Ok(None);
            }
            connection
                .query_row(
                    "SELECT cancel_requested FROM jobs WHERE id = ?1 AND lease_owner = ?2",
                    params![id, owner],
                    |row| row.get::<_, bool>(0),
                )
                .optional()
                .map_err(Into::into)
        })
        .await
    }

    pub(super) async fn checkpoint(
        &self,
        id: String,
        owner: String,
        progress: Value,
    ) -> Result<(), JobError> {
        let json = serde_json::to_string(&progress)?;
        let connection = self.connection.clone();
        run_blocking(connection, move |connection| {
            let changed = connection.execute(
                "UPDATE jobs SET progress_json = ?3, updated_at_ms = ?4 WHERE id = ?1 AND state = 'running' AND lease_owner = ?2",
                params![id, owner, json, now_ms()],
            )?;
            if changed == 0 {
                return Err(JobError::new("job lease was lost before checkpoint"));
            }
            Ok(())
        })
        .await
    }

    pub(super) async fn finish(
        &self,
        id: String,
        owner: String,
        result: Value,
    ) -> Result<bool, JobError> {
        let result = serde_json::to_string(&result)?;
        let connection = self.connection.clone();
        run_blocking(connection, move |connection| {
            let now = now_ms();
            let transaction = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let changed = transaction.execute(
                "UPDATE jobs SET state = CASE WHEN cancel_requested = 1 THEN 'cancelled' ELSE 'succeeded' END, result_json = ?3, lease_owner = NULL, lease_until_ms = NULL, updated_at_ms = ?4, finished_at_ms = ?4 WHERE id = ?1 AND state = 'running' AND lease_owner = ?2",
                params![id, owner, result, now],
            )?;
            if changed > 0 {
                let state = transaction.query_row(
                    "SELECT state FROM jobs WHERE id = ?1",
                    [&id],
                    |row| row.get::<_, String>(0),
                )?;
                transaction.execute(
                    "INSERT INTO job_events(job_id, event, occurred_at_ms, detail_json) VALUES (?1, ?2, ?3, ?4)",
                    params![id, state, now, result],
                )?;
            }
            transaction.commit()?;
            Ok(changed > 0)
        })
        .await
    }

    pub(super) async fn reschedule(
        &self,
        id: String,
        owner: String,
        delay: Duration,
    ) -> Result<bool, JobError> {
        let connection = self.connection.clone();
        run_blocking(connection, move |connection| {
            let transaction = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let now = now_ms();
            let cancelled = transaction
                .query_row(
                    "SELECT cancel_requested FROM jobs WHERE id = ?1 AND state = 'running' AND lease_owner = ?2",
                    params![id, owner],
                    |row| row.get::<_, bool>(0),
                )
                .optional()?;
            let Some(cancelled) = cancelled else {
                transaction.commit()?;
                return Ok(false);
            };
            let state = if cancelled { "cancelled" } else { "pending" };
            let finished_at = cancelled.then_some(now);
            let delay_ms = delay.as_millis().min(i64::MAX as u128) as i64;
            transaction.execute(
                "UPDATE jobs SET state = ?3, lease_owner = NULL, lease_until_ms = NULL, run_after_ms = ?4, updated_at_ms = ?5, finished_at_ms = ?6 WHERE id = ?1 AND state = 'running' AND lease_owner = ?2",
                params![id, owner, state, now.saturating_add(delay_ms), now, finished_at],
            )?;
            transaction.execute(
                "INSERT INTO job_events(job_id, event, occurred_at_ms, detail_json) VALUES (?1, ?2, ?3, json_object('delay_ms', ?4))",
                params![id, state, now, delay_ms],
            )?;
            transaction.commit()?;
            Ok(true)
        })
        .await
    }

    pub(super) async fn fail(
        &self,
        id: String,
        owner: String,
        message: String,
        retryable: bool,
    ) -> Result<Option<JobStatus>, JobError> {
        let message: String = message.chars().take(MAX_ERROR_LENGTH).collect();
        let connection = self.connection.clone();
        run_blocking(connection, move |connection| {
            let transaction = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let current = transaction
                .query_row(
                    "SELECT attempts, max_attempts, cancel_requested FROM jobs WHERE id = ?1 AND state = 'running' AND lease_owner = ?2",
                    params![id, owner],
                    |row| Ok((row.get::<_, u32>(0)?, row.get::<_, u32>(1)?, row.get::<_, bool>(2)?)),
                )
                .optional()?;
            let Some((attempts, max_attempts, cancel_requested)) = current else {
                transaction.commit()?;
                return Ok(None);
            };
            let now = now_ms();
            let status = if cancel_requested {
                JobStatus::Cancelled
            } else if retryable && attempts < max_attempts {
                JobStatus::RetryWait
            } else {
                JobStatus::Failed
            };
            let delay = if status == JobStatus::RetryWait {
                let seconds = 2_u64
                    .saturating_pow(attempts.saturating_sub(1).min(10))
                    .min(MAX_BACKOFF_SECONDS);
                seconds.saturating_mul(1000) as i64
            } else {
                0
            };
            transaction.execute(
                "UPDATE jobs SET state = ?3, last_error = ?4, run_after_ms = ?5, lease_owner = NULL, lease_until_ms = NULL, updated_at_ms = ?6, finished_at_ms = CASE WHEN ?3 IN ('failed', 'cancelled') THEN ?6 ELSE NULL END WHERE id = ?1 AND state = 'running' AND lease_owner = ?2",
                params![id, owner, status.as_str(), message, now.saturating_add(delay), now],
            )?;
            transaction.execute(
                "INSERT INTO job_events(job_id, event, occurred_at_ms, detail_json) VALUES (?1, ?2, ?3, json_object('message', ?4))",
                params![id, status.as_str(), now, message],
            )?;
            transaction.commit()?;
            Ok(Some(status))
        })
        .await
    }
}
