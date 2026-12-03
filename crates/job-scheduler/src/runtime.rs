//! Scheduler lifecycle, bounded dispatch, and lease renewal.

use super::*;

impl JobScheduler {
    pub fn open(path: impl AsRef<Path>, config: SchedulerConfig) -> Result<Self, JobError> {
        if config.concurrency == 0 || config.concurrency > 64 {
            return Err(JobError::new("job concurrency must be between 1 and 64"));
        }
        if config.lease_duration < Duration::from_secs(3) {
            return Err(JobError::new(
                "job lease duration must be at least 3 seconds",
            ));
        }
        if !(1..=3650).contains(&config.retention_days) {
            return Err(JobError::new(
                "job retention must be between 1 and 3650 days",
            ));
        }
        Ok(Self {
            store: JobStore::open(path)?,
            config,
            handlers: Arc::new(RwLock::new(HashMap::new())),
            last_prune_ms: Arc::new(AtomicU64::new(0)),
        })
    }

    pub fn store(&self) -> JobStore {
        self.store.clone()
    }

    pub async fn register_handler(
        &self,
        kind: impl Into<String>,
        handler: Arc<dyn JobHandler>,
    ) -> Result<(), JobError> {
        let kind = kind.into();
        validate_job_name("kind", &kind)?;
        self.handlers.write().await.insert(kind, handler);
        Ok(())
    }

    pub fn start(
        &self,
        activity: Arc<ActivityTracker>,
        service_ready: Arc<std::sync::atomic::AtomicBool>,
    ) -> JobRuntime {
        let (stop, receiver) = watch::channel(false);
        let mut tasks = JoinSet::new();
        for index in 0..self.config.concurrency {
            let scheduler = self.clone();
            let activity = activity.clone();
            let service_ready = service_ready.clone();
            let receiver = receiver.clone();
            tasks.spawn(async move {
                scheduler
                    .worker_loop(index, activity, service_ready, receiver)
                    .await;
            });
        }
        JobRuntime { stop, tasks }
    }

    async fn worker_loop(
        &self,
        index: usize,
        activity: Arc<ActivityTracker>,
        service_ready: Arc<std::sync::atomic::AtomicBool>,
        mut stop: watch::Receiver<bool>,
    ) {
        let worker_id = format!("{}-{index}", Uuid::new_v4());
        loop {
            if *stop.borrow() {
                break;
            }
            if let Err(error) = self.store.materialize_due_schedules().await {
                tracing::error!(error = %error, "could not materialize due scheduled jobs");
            }
            if !service_ready.load(Ordering::Acquire)
                || self
                    .config
                    .daily_utc_window
                    .is_some_and(|window| !window.is_open_at(SystemTime::now()))
            {
                tokio::select! {
                    _ = stop.changed() => {},
                    _ = time::sleep(self.config.poll_interval) => {},
                }
                continue;
            }
            let handlers = self.handlers.read().await.clone();
            if handlers.is_empty() {
                tokio::select! {
                    _ = stop.changed() => {},
                    _ = time::sleep(self.config.poll_interval) => {},
                }
                continue;
            }
            let idle = activity.is_idle_for(Duration::from_secs(self.config.idle_seconds));
            let kinds = handlers
                .iter()
                .filter(|(_, handler)| idle || handler.run_during_foreground_activity())
                .map(|(kind, _)| kind.clone())
                .collect::<Vec<_>>();
            if kinds.is_empty() {
                tokio::select! {
                    _ = stop.changed() => {},
                    _ = time::sleep(self.config.poll_interval) => {},
                }
                continue;
            }

            self.prune_terminal_jobs_if_due().await;
            let job = match self
                .store
                .claim(worker_id.clone(), kinds, self.config.lease_duration)
                .await
            {
                Ok(job) => job,
                Err(error) => {
                    tracing::error!(error = %error, "could not claim durable job");
                    tokio::time::sleep(self.config.poll_interval).await;
                    continue;
                }
            };
            let Some(job) = job else {
                tokio::select! {
                    _ = stop.changed() => {},
                    _ = time::sleep(self.config.poll_interval) => {},
                }
                continue;
            };
            let Some(handler) = handlers.get(&job.kind).cloned() else {
                continue;
            };
            let lease_owner = job.lease_owner.clone().unwrap_or_else(|| worker_id.clone());
            self.execute(job, lease_owner, handler, &mut stop).await;
        }
    }

    async fn execute(
        &self,
        job: JobRecord,
        owner: String,
        handler: Arc<dyn JobHandler>,
        stop: &mut watch::Receiver<bool>,
    ) {
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let context = JobContext {
            job: job.clone(),
            owner: owner.clone(),
            store: self.store.clone(),
            cancellation: cancel_rx,
        };
        let mut future = AssertUnwindSafe(handler.execute(context)).catch_unwind();
        let heartbeat_period = (self.config.lease_duration / 3).max(Duration::from_secs(1));
        let mut heartbeat = time::interval(heartbeat_period);
        heartbeat.tick().await;
        let outcome = loop {
            tokio::select! {
                result = &mut future => {
                    let outcome = result.unwrap_or_else(|_| JobOutcome::Failed {
                        message: "job handler panicked".to_string(),
                        retryable: true,
                    });
                    break Some(outcome);
                },
                _ = heartbeat.tick() => {
                    match self.store.heartbeat(job.id.clone(), owner.clone(), self.config.lease_duration).await {
                        Ok(Some(cancelled)) => {
                            if cancelled {
                                let _ = cancel_tx.send(true);
                            }
                        }
                        Ok(None) => {
                            let _ = cancel_tx.send(true);
                            tracing::warn!(job_id = %job.id, "job lease was lost; discarding late result");
                            break None;
                        }
                        Err(error) => {
                            tracing::error!(job_id = %job.id, error = %error, "job lease heartbeat failed");
                            let _ = cancel_tx.send(true);
                            break None;
                        }
                    }
                }
                _ = stop.changed() => {
                    if *stop.borrow() {
                        // Let the current atomic work unit finish during shutdown.
                        continue;
                    }
                }
            }
        };

        let Some(outcome) = outcome else {
            return;
        };
        let result = match outcome {
            JobOutcome::Succeeded(result) => self.store.finish(job.id.clone(), owner, result).await,
            JobOutcome::Reschedule { delay } => {
                self.store.reschedule(job.id.clone(), owner, delay).await
            }
            JobOutcome::Failed { message, retryable } => self
                .store
                .fail(job.id.clone(), owner, message, retryable)
                .await
                .map(|_| true),
        };
        if let Err(error) = result {
            tracing::error!(job_id = %job.id, error = %error, "could not persist job result");
            return;
        }
        match self.store.get(job.id.clone()).await {
            Ok(Some(record))
                if matches!(
                    record.status,
                    JobStatus::Succeeded | JobStatus::Failed | JobStatus::Cancelled
                ) =>
            {
                handler.after_terminal(&record).await;
            }
            Ok(_) => {}
            Err(error) => {
                tracing::error!(job_id = %job.id, error = %error, "could not load terminal job for cleanup")
            }
        }
    }

    async fn prune_terminal_jobs_if_due(&self) {
        let now = now_ms().max(0) as u64;
        let last = self.last_prune_ms.load(Ordering::Acquire);
        if now.saturating_sub(last) < PRUNE_INTERVAL.as_millis() as u64
            || self
                .last_prune_ms
                .compare_exchange(last, now, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            return;
        }
        if let Err(error) = self.store.prune_terminal(self.config.retention_days).await {
            tracing::error!(error = %error, "could not prune retained job history");
        }
    }
}

impl JobRuntime {
    pub async fn shutdown(mut self, timeout: Duration) {
        let _ = self.stop.send(true);
        let drain = async {
            while let Some(result) = self.tasks.join_next().await {
                if let Err(error) = result {
                    tracing::warn!(error = %error, "job dispatcher task exited unexpectedly");
                }
            }
        };
        if time::timeout(timeout, drain).await.is_err() {
            tracing::warn!(
                "job dispatcher drain deadline expired; active leases will recover after expiry"
            );
            self.tasks.abort_all();
            while self.tasks.join_next().await.is_some() {}
        }
    }
}

impl Drop for JobRuntime {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
        self.tasks.abort_all();
    }
}
