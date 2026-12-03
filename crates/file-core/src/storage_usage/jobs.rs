//! Durable catalog, verification, inventory, maintenance, and audit handlers.

use super::*;

pub(crate) async fn register_jobs(state: &AppState) -> Result<(), String> {
    let scheduler = &state.job_scheduler;
    let catalog = state
        .storage_catalog
        .clone()
        .ok_or_else(|| "storage catalog is disabled".to_string())?;
    catalog.start_view_counter_worker()?;
    register_inventory_handler(
        scheduler,
        catalog.clone(),
        state.storage_operator.clone(),
        state.activity.clone(),
        state.background_idle_seconds,
        Some(state.clone()),
    )
    .await?;
    scheduler
        .register_handler(
            CATALOG_JOB_KIND,
            Arc::new(CatalogRecoveryHandler {
                state: state.clone(),
                catalog: catalog.clone(),
            }),
        )
        .await
        .map_err(|error| error.to_string())?;
    scheduler
        .register_handler(
            VERIFY_JOB_KIND,
            Arc::new(VerificationHandler {
                state: state.clone(),
                catalog: catalog.clone(),
            }),
        )
        .await
        .map_err(|error| error.to_string())?;
    scheduler
        .register_handler(
            MAINTENANCE_JOB_KIND,
            Arc::new(MaintenanceHandler {
                state: state.clone(),
                catalog: catalog.clone(),
            }),
        )
        .await
        .map_err(|error| error.to_string())?;
    for (operation_id, method, namespace, resource_id, slot) in catalog.pending_mutations().await? {
        let mut job = NewJob::system(
            CATALOG_JOB_QUEUE,
            CATALOG_JOB_KIND,
            json!({"operation_id":operation_id,"method":method,"namespace":namespace,"resource_id":resource_id,"slot":slot}),
        );
        job.dedupe_key = Some(format!("storage-catalog-recovery:{operation_id}"));
        job.priority = 10;
        job.max_attempts = 10;
        scheduler
            .store()
            .enqueue(job)
            .await
            .map_err(|error| error.to_string())?;
    }
    scheduler
        .register_handler(
            AUDIT_JOB_KIND,
            Arc::new(PolicyAuditHandler {
                state: state.clone(),
                catalog: catalog.clone(),
            }),
        )
        .await
        .map_err(|error| error.to_string())?;
    for (audit_id, scan_id, fingerprint) in catalog.orphaned_audits().await? {
        let mut job = NewJob::system(
            AUDIT_JOB_QUEUE,
            AUDIT_JOB_KIND,
            json!({"audit_id": audit_id}),
        );
        job.dedupe_key = Some(format!("storage-policy-audit:{audit_id}"));
        job.policy_snapshot = json!({"inventory_scan_id":scan_id,"policy_fingerprint":fingerprint});
        job.priority = -20;
        job.max_attempts = 5;
        let job_id = scheduler
            .store()
            .enqueue(job)
            .await
            .map_err(|error| error.to_string())?;
        catalog.attach_audit_job(audit_id, job_id).await?;
    }
    scheduler
        .store()
        .register_interval_schedule(IntervalSchedule {
            id: "storage-inventory-periodic".to_string(),
            queue: INVENTORY_JOB_QUEUE.to_string(),
            kind: INVENTORY_JOB_KIND.to_string(),
            payload: Value::Null,
            policy_snapshot: json!({ "scope": "image-webp-slots" }),
            priority: -10,
            max_attempts: 5,
            interval: Duration::from_secs(state.storage_inventory_interval_seconds),
            run_immediately: true,
        })
        .await
        .map_err(|error| error.to_string())
}

pub(super) async fn register_inventory_handler(
    scheduler: &JobScheduler,
    catalog: StorageCatalog,
    operator: Operator,
    activity: Arc<ActivityTracker>,
    idle_seconds: u64,
    state: Option<AppState>,
) -> Result<(), String> {
    scheduler
        .register_handler(
            INVENTORY_JOB_KIND,
            Arc::new(InventoryHandler {
                catalog,
                operator,
                activity,
                idle_seconds,
                state,
            }),
        )
        .await
        .map_err(|error| error.to_string())
}

struct InventoryHandler {
    catalog: StorageCatalog,
    operator: Operator,
    activity: Arc<ActivityTracker>,
    idle_seconds: u64,
    state: Option<AppState>,
}

struct CatalogRecoveryHandler {
    state: AppState,
    catalog: StorageCatalog,
}
struct VerificationHandler {
    state: AppState,
    catalog: StorageCatalog,
}
struct MaintenanceHandler {
    state: AppState,
    catalog: StorageCatalog,
}

impl JobHandler for CatalogRecoveryHandler {
    fn execute<'a>(&'a self, context: JobContext) -> JobFuture<'a> {
        Box::pin(async move {
            let payload = &context.job.payload;
            let operation_id = payload
                .get("operation_id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let namespace = payload
                .get("namespace")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let resource_id = payload
                .get("resource_id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let slot = payload
                .get("slot")
                .and_then(Value::as_u64)
                .map(|value| value as u8);
            let result = async {
                let object = if let Some(slot) = slot {
                    let key =
                        crate::images::ImageKey::new(namespace.clone(), resource_id.clone(), slot)
                            .map_err(|error| format!("invalid journal key: {error:?}"))?;
                    match self.state.store.stat(&key).await {
                        Ok(metadata) => Some(InventoryObject {
                            key: format!("{namespace}/{resource_id}/{slot:02}.webp"),
                            namespace: namespace.clone(),
                            resource_id: resource_id.clone(),
                            slot,
                            size_bytes: metadata.content_length,
                            etag: metadata.etag,
                            modified_at: metadata.last_modified.map(|value| {
                                value
                                    .duration_since(UNIX_EPOCH)
                                    .unwrap_or_default()
                                    .as_secs()
                                    .to_string()
                            }),
                        }),
                        Err(ApiError::NotFound(_)) => None,
                        Err(error) => return Err(format!("storage stat failed: {error:?}")),
                    }
                } else {
                    None
                };
                self.catalog
                    .apply_mutation(operation_id, namespace, resource_id, slot, object.clone())
                    .await?;
                if let Some(object) = object {
                    enqueue_verification(&self.state, &self.catalog, object)
                        .await
                        .map_err(|error| format!("verification enqueue failed: {error:?}"))?;
                }
                Ok::<(), String>(())
            }
            .await;
            match result {
                Ok(()) => JobOutcome::Succeeded(json!({"recovered":true})),
                Err(message) => JobOutcome::Failed {
                    message,
                    retryable: true,
                },
            }
        })
    }
}

impl JobHandler for VerificationHandler {
    fn execute<'a>(&'a self, mut context: JobContext) -> JobFuture<'a> {
        Box::pin(async move {
            let result = self.run(&mut context).await;
            match result {
                Ok(result) => JobOutcome::Succeeded(result),
                Err(message) => JobOutcome::Failed {
                    message,
                    retryable: true,
                },
            }
        })
    }
}

impl VerificationHandler {
    async fn run(&self, context: &mut JobContext) -> Result<Value, String> {
        wait_until_idle(&self.state, context).await?;
        let object: InventoryObject = serde_json::from_value(context.job.payload.clone())
            .map_err(|error| error.to_string())?;
        let snapshot: AuditPolicySnapshot = serde_json::from_value(
            context
                .job
                .policy_snapshot
                .get("policy")
                .cloned()
                .unwrap_or(Value::Null),
        )
        .map_err(|error| format!("invalid verification policy snapshot: {error}"))?;
        let fingerprint = context
            .job
            .policy_snapshot
            .get("fingerprint")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        if self
            .catalog
            .verification_matches(&object, fingerprint.clone())
            .await?
        {
            return Ok(json!({"skipped":"already_verified"}));
        }
        let auditor = PolicyAuditHandler {
            state: self.state.clone(),
            catalog: self.catalog.clone(),
        };
        let result = auditor.inspect_object(&object, &snapshot).await?;
        let (status, observed, needs_maintenance) = match result {
            AuditObjectResult::Compliant(observed) => ("compliant", observed, false),
            AuditObjectResult::Finding(code, observed) => {
                let repairable = !code.contains("invalid_or_unsupported_image");
                ("violation", observed, repairable)
            }
            AuditObjectResult::Uninspectable(code, observed) => (
                "uninspectable",
                json!({"code":code,"details":observed}),
                false,
            ),
            AuditObjectResult::Changed(observed) => ("changed", observed, false),
        };
        self.catalog
            .record_verification(
                object.clone(),
                fingerprint.clone(),
                status.into(),
                observed.clone(),
            )
            .await?;
        if needs_maintenance {
            let mut job = NewJob::system(
                MAINTENANCE_JOB_QUEUE,
                MAINTENANCE_JOB_KIND,
                serde_json::to_value(&object).map_err(|error| error.to_string())?,
            );
            job.dedupe_key = Some(format!(
                "storage-maintenance:{}:{}",
                object.key, fingerprint
            ));
            job.policy_snapshot = json!({"policy":snapshot,"fingerprint":fingerprint,"expected_etag":object.etag,"expected_size":object.size_bytes});
            job.priority = -40;
            job.max_attempts = 3;
            self.state
                .job_scheduler
                .store()
                .enqueue(job)
                .await
                .map_err(|error| error.to_string())?;
        }
        Ok(json!({"object_key":object.key,"status":status,"maintenance_queued":needs_maintenance}))
    }
}

impl JobHandler for MaintenanceHandler {
    fn execute<'a>(&'a self, mut context: JobContext) -> JobFuture<'a> {
        Box::pin(async move {
            match self.run(&mut context).await {
                Ok(value) => JobOutcome::Succeeded(value),
                Err(message) => JobOutcome::Failed {
                    message,
                    retryable: true,
                },
            }
        })
    }
}

impl MaintenanceHandler {
    async fn run(&self, context: &mut JobContext) -> Result<Value, String> {
        wait_until_idle(&self.state, context).await?;
        let object: InventoryObject = serde_json::from_value(context.job.payload.clone())
            .map_err(|error| error.to_string())?;
        let captured_policy: AuditPolicySnapshot = serde_json::from_value(
            context
                .job
                .policy_snapshot
                .get("policy")
                .cloned()
                .unwrap_or(Value::Null),
        )
        .map_err(|error| format!("invalid maintenance policy: {error}"))?;
        let current_snapshot = policy_snapshot(&self.state);
        if policy_fingerprint(&current_snapshot)
            .map_err(|error| format!("could not fingerprint current policy: {error:?}"))?
            != context
                .job
                .policy_snapshot
                .get("fingerprint")
                .and_then(Value::as_str)
                .unwrap_or_default()
        {
            enqueue_verification(&self.state, &self.catalog, object.clone())
                .await
                .map_err(|error| {
                    format!("could not queue verification for changed policy: {error:?}")
                })?;
            return Ok(json!({"status":"policy_changed"}));
        }
        let policy = captured_policy.policy_for(&object.namespace);
        if object.size_bytes > self.state.max_request_source_bytes as u64 {
            return Err(format!(
                "{} exceeds the configured inspection/input limit",
                object.key
            ));
        }
        let key = crate::images::ImageKey::new(
            object.namespace.clone(),
            object.resource_id.clone(),
            object.slot,
        )
        .map_err(|error| format!("invalid object key: {error:?}"))?;
        let admission = self
            .state
            .admit_background_read(object.size_bytes as usize)
            .map_err(|error| format!("maintenance memory admission unavailable: {error:?}"))?;
        let (metadata, bytes) = match self.state.store.read_snapshot(&key).await {
            Ok(value) => value,
            Err(ApiError::NotFound(_)) => return Ok(json!({"status":"object_removed"})),
            Err(error) => return Err(format!("could not read object: {error:?}")),
        };
        if metadata.content_length != object.size_bytes
            || (object.etag.is_some() && metadata.etag != object.etag)
        {
            return Ok(json!({"status":"superseded"}));
        }
        #[allow(unused_variables)]
        let request = processor_contract::ProcessingRequest {
            source: axum::body::Bytes::from(bytes),
            declared_media_type: None,
            limits: processor_contract::ProcessingLimits {
                max_output_bytes: Some(policy.max_output_bytes as u64),
            },
            options: json!({
                "output_width": policy.output_width,
                "output_height": policy.output_height,
                "max_decode_dimension": self.state.max_decode_dimension,
                "max_decode_allocation_bytes": self.state.max_decode_allocation_bytes,
            }),
            queue_wait_us: 0,
        };
        #[allow(unused_variables)]
        let stage_key = format!(
            "__image_worker_results/maintenance/{}/{}/output.webp",
            context.job.id, context.job.attempts
        );
        #[cfg(feature = "workers")]
        let remote_output = self
            .state
            .worker_dispatcher
            .dispatch_image(
                &context.job.id,
                u64::from(context.job.attempts),
                &stage_key,
                request.clone(),
            )
            .await
            .map_err(|error| error.message)?;
        #[cfg(not(feature = "workers"))]
        let remote_output = false;

        #[allow(unused_mut)]
        let mut local_output: Option<processor_contract::ProcessingOutput> = None;
        #[cfg(feature = "workers")]
        let remote_selected = remote_output.is_some();
        #[cfg(not(feature = "workers"))]
        let remote_selected = remote_output;
        if !remote_selected {
            #[cfg(feature = "image-inprocess")]
            {
                let queue_started = std::time::Instant::now();
                let memory_permit = self
                    .state
                    .try_admit_image_processing(policy.output_width, policy.output_height)
                    .map_err(|_| {
                        "image processing memory budget is busy; retry maintenance later"
                            .to_string()
                    })?;
                let permit = self
                    .state
                    .image_jobs
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| {
                        "image processing capacity is busy; retry maintenance later".to_string()
                    })?;
                let mut request = request;
                request.queue_wait_us = queue_started.elapsed().as_micros() as u64;
                let processor = self.state.image_processor.clone();
                local_output = Some(
                    tokio::task::spawn_blocking(move || {
                        let _permit = permit;
                        let _memory_permit = memory_permit;
                        processor.process(request)
                    })
                    .await
                    .map_err(|error| error.to_string())?
                    .map_err(|error| error.to_string())?,
                );
            }
            #[cfg(not(feature = "image-inprocess"))]
            {
                return Err(
                    "no image worker is available to perform required maintenance".to_string(),
                );
            }
        }
        drop(admission);
        #[allow(unused_mut)]
        let mut staged_result_key: Option<String> = None;
        let mut expected_output_size = None;
        #[cfg(feature = "workers")]
        if let Some(output) = remote_output {
            let output_size = output.reference.size_bytes.unwrap_or_default();
            if !image_output_matches_policy(
                &output.media_type,
                &output.metadata,
                output_size,
                policy.max_output_bytes,
                policy.output_width,
                policy.output_height,
            ) {
                let _ = self
                    .state
                    .store
                    .delete_worker_result_staging(&stage_key)
                    .await;
                return Err("worker output violates the captured image policy".into());
            }
            let expected_size = output
                .reference
                .size_bytes
                .filter(|size| *size > 0 && *size <= policy.max_output_bytes as u64)
                .ok_or_else(|| "worker output size violates the captured policy".to_string())?;
            let staged = self
                .state
                .store
                .stat_worker_result_staging(&stage_key)
                .await
                .map_err(|error| format!("could not stat worker result: {error:?}"))?;
            if staged.content_length != expected_size {
                let _ = self
                    .state
                    .store
                    .delete_worker_result_staging(&stage_key)
                    .await;
                return Err("worker result size does not match its report".into());
            }
            staged_result_key = Some(stage_key);
            expected_output_size = Some(expected_size);
        }
        if let Some(output) = local_output.as_ref() {
            if !image_output_matches_policy(
                &output.media_type,
                &output.metadata,
                output.bytes.len() as u64,
                policy.max_output_bytes,
                policy.output_width,
                policy.output_height,
            ) {
                return Err("local output violates the captured image policy".into());
            }
            expected_output_size = Some(output.bytes.len() as u64);
        }
        let expected_output_size = expected_output_size
            .ok_or_else(|| "image processing returned no output".to_string())?;
        let expected_etag = context
            .job
            .policy_snapshot
            .get("expected_etag")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if expected_etag != metadata.etag {
            return Ok(json!({"status":"superseded"}));
        }
        let operation_id = uuid::Uuid::new_v4().to_string();
        self.catalog
            .journal_mutation(
                operation_id.clone(),
                "MAINTENANCE",
                object.namespace.clone(),
                object.resource_id.clone(),
                Some(object.slot),
            )
            .await?;
        let write_result = if let Some(staged_key) = staged_result_key.as_deref() {
            self.state
                .store
                .replace_if_unchanged_from_worker_result(
                    &key,
                    &metadata,
                    staged_key,
                    expected_output_size,
                )
                .await
        } else {
            self.state
                .store
                .replace_if_unchanged(
                    &key,
                    &metadata,
                    local_output
                        .ok_or_else(|| "local image output is missing".to_string())?
                        .bytes,
                )
                .await
        };
        let written = match write_result {
            Ok(written) => written,
            Err(error) => {
                queue_mutation_recovery(
                    &self.state,
                    Some(operation_id),
                    "MAINTENANCE",
                    &object.namespace,
                    &object.resource_id,
                    Some(object.slot),
                )
                .await;
                return Err(format!("conditional maintenance write failed: {error:?}"));
            }
        };
        complete_http_mutation(
            &self.state,
            Some(operation_id),
            &object.namespace,
            &object.resource_id,
            Some(object.slot),
            None,
            None,
        )
        .await
        .map_err(|error| format!("post-maintenance catalog update failed: {error:?}"))?;
        if !written {
            if let Some(staged_key) = staged_result_key.as_deref() {
                let _ = self
                    .state
                    .store
                    .delete_worker_result_staging(staged_key)
                    .await;
            }
            return Ok(json!({"status":"superseded"}));
        }
        if let Some(staged_key) = staged_result_key.as_deref() {
            self.state
                .store
                .verify_and_delete_worker_result_staging(staged_key, &key, expected_output_size)
                .await
                .map_err(|error| format!("could not verify and clean worker output: {error:?}"))?;
        }
        Ok(json!({"status":"reprocessed","object_key":object.key}))
    }
}

async fn wait_until_idle(state: &AppState, context: &JobContext) -> Result<(), String> {
    let quiet = Duration::from_secs(state.background_idle_seconds);
    while !state.activity.is_idle_for(quiet) {
        if context.cancellation_requested() {
            return Err("Background job cancelled during idle wait".into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}

struct PolicyAuditHandler {
    state: AppState,
    catalog: StorageCatalog,
}

impl JobHandler for PolicyAuditHandler {
    fn execute<'a>(&'a self, mut context: JobContext) -> JobFuture<'a> {
        Box::pin(async move {
            let audit_id = context
                .job
                .payload
                .get("audit_id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            if audit_id.is_empty() {
                return JobOutcome::Failed {
                    message: "Missing audit_id".into(),
                    retryable: false,
                };
            }
            match self.run_audit(&mut context, &audit_id).await {
                Ok(()) => JobOutcome::Succeeded(json!({"audit_id":audit_id,"status":"complete"})),
                Err(error) => {
                    let status = if context.job.attempts >= context.job.max_attempts {
                        "failed"
                    } else {
                        "retry_wait"
                    };
                    let _ = self.catalog.set_audit_status(audit_id, status).await;
                    JobOutcome::Failed {
                        message: error,
                        retryable: true,
                    }
                }
            }
        })
    }
}

impl PolicyAuditHandler {
    async fn run_audit(&self, context: &mut JobContext, audit_id: &str) -> Result<(), String> {
        let (scan_id, scope, snapshot, mut cursor) =
            self.catalog.audit_payload(audit_id.to_string()).await?;
        self.catalog
            .set_audit_status(audit_id.to_string(), "running")
            .await?;
        loop {
            if context.cancellation_requested() {
                self.catalog
                    .set_audit_status(audit_id.to_string(), "cancelled")
                    .await?;
                return Ok(());
            }
            let batch = self
                .catalog
                .audit_objects(scan_id.clone(), scope.clone(), cursor.clone())
                .await?;
            if batch.is_empty() {
                break;
            }
            for object in batch.iter().cloned() {
                if context.cancellation_requested() {
                    self.catalog
                        .set_audit_status(audit_id.to_string(), "cancelled")
                        .await?;
                    return Ok(());
                }
                let result = self.inspect_object(&object, &snapshot).await?;
                self.catalog
                    .record_audit_result(audit_id.to_string(), object.clone(), result)
                    .await?;
                cursor = Some(object.key);
                context
                    .checkpoint(
                        json!({"audit_id":audit_id,"last_object_key":cursor,"scan_id":scan_id}),
                    )
                    .await
                    .map_err(|error| error.to_string())?;
            }
            if batch.len() < AUDIT_BATCH_SIZE {
                break;
            }
            while !self
                .state
                .activity
                .is_idle_for(Duration::from_secs(self.state.background_idle_seconds))
            {
                if context.cancellation_requested() {
                    self.catalog
                        .set_audit_status(audit_id.to_string(), "cancelled")
                        .await?;
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        self.catalog
            .set_audit_status(audit_id.to_string(), "complete")
            .await
    }

    async fn inspect_object(
        &self,
        object: &InventoryObject,
        snapshot: &AuditPolicySnapshot,
    ) -> Result<AuditObjectResult, String> {
        let policy = snapshot.policy_for(&object.namespace);
        if object.size_bytes > self.state.max_request_source_bytes as u64 {
            return Ok(AuditObjectResult::Uninspectable(
                "too_large_to_inspect".into(),
                json!({"size_bytes":object.size_bytes,"inspection_limit_bytes":self.state.max_request_source_bytes}),
            ));
        }
        let admission = self
            .state
            .admit_background_read(object.size_bytes as usize)
            .map_err(|error| format!("Audit admission unavailable: {error:?}"))?;
        let permit = self
            .state
            .image_jobs
            .clone()
            .try_acquire_owned()
            .map_err(|_| "Image processing capacity is busy".to_string())?;
        let key = crate::images::ImageKey::new(
            object.namespace.clone(),
            object.resource_id.clone(),
            object.slot,
        )
        .map_err(|error| format!("Invalid indexed image key: {error:?}"))?;
        let (metadata, bytes) = match self.state.store.read_snapshot(&key).await {
            Ok(snapshot) => snapshot,
            Err(ApiError::NotFound(_)) => {
                return Ok(AuditObjectResult::Changed(
                    json!({"reason":"object_missing"}),
                ));
            }
            Err(error) => return Err(format!("Could not read {}: {error:?}", object.key)),
        };
        if metadata.content_length != object.size_bytes
            || (object.etag.is_some() && metadata.etag != object.etag)
        {
            return Ok(AuditObjectResult::Changed(
                json!({"inventory_size_bytes":object.size_bytes,"current_size_bytes":metadata.content_length,"inventory_etag":object.etag,"current_etag":metadata.etag}),
            ));
        }
        let memory_permit = self
            .state
            .try_admit_image_processing(policy.output_width, policy.output_height)
            .map_err(|_| "Image processing memory budget is busy".to_string())?;
        let max_decode_dimension = self.state.max_decode_dimension;
        let max_decode_allocation_bytes = self.state.max_decode_allocation_bytes;
        let inspect = tokio::task::spawn_blocking(move || {
            let _memory_permit = memory_permit;
            crate::images::reduction::inspect_image_with_limits(
                &bytes,
                max_decode_dimension,
                max_decode_allocation_bytes,
            )
            .map(|inspection| (inspection, bytes.len()))
        })
        .await
        .map_err(|error| format!("Image inspection task failed: {error}"))?;
        drop(permit);
        drop(admission);
        let (inspection, size_bytes) = match inspect {
            Ok(result) => result,
            Err(error) => {
                return Ok(AuditObjectResult::Finding(
                    "invalid_or_unsupported_image".into(),
                    json!({"size_bytes":metadata.content_length,"error":error}),
                ));
            }
        };
        let mut violations = Vec::new();
        if inspection.format != "webp" {
            violations.push("format");
        }
        if inspection.animated {
            violations.push("animated_image");
        }
        if inspection.width > policy.output_width || inspection.height > policy.output_height {
            violations.push("dimensions_exceed_policy");
        }
        if size_bytes > policy.max_output_bytes {
            violations.push("output_size_exceeds_policy");
        }
        let observed = json!({"format":inspection.format,"width":inspection.width,"height":inspection.height,"animated":inspection.animated,"size_bytes":size_bytes,"policy":{"max_output_bytes":policy.max_output_bytes,"max_width":policy.output_width,"max_height":policy.output_height,"profile":policy.profile_name}});
        if violations.is_empty() {
            Ok(AuditObjectResult::Compliant(observed))
        } else {
            Ok(AuditObjectResult::Finding(violations.join(","), observed))
        }
    }
}

impl JobHandler for InventoryHandler {
    fn execute<'a>(&'a self, context: JobContext) -> JobFuture<'a> {
        Box::pin(async move {
            match self.reconcile(&context).await {
                Ok(count) => JobOutcome::Succeeded(json!({ "objects_seen": count })),
                Err(error) => {
                    self.catalog.fail_scan(&context.job.id, &error).await;
                    JobOutcome::Failed {
                        message: error,
                        retryable: true,
                    }
                }
            }
        })
    }
}

impl InventoryHandler {
    async fn reconcile(&self, context: &JobContext) -> Result<u64, String> {
        let scan_id = context.job.id.clone();
        self.catalog.begin_scan(&scan_id).await?;
        let mut lister = self
            .operator
            .lister_with("")
            .recursive(true)
            .await
            .map_err(|error| error.to_string())?;
        let mut batch = Vec::with_capacity(INVENTORY_BATCH_SIZE);
        let mut count = 0_u64;
        while let Some(entry) = lister.next().await {
            if context.cancellation_requested() {
                return Err("Inventory job was cancelled".to_string());
            }
            let entry = entry.map_err(|error| error.to_string())?;
            if entry.metadata().mode() != EntryMode::FILE {
                continue;
            }
            let Some(object) = parse_inventory_object(&entry) else {
                continue;
            };
            batch.push(object);
            count += 1;
            if batch.len() >= INVENTORY_BATCH_SIZE {
                self.catalog
                    .upsert_batch(&scan_id, std::mem::take(&mut batch))
                    .await?;
                context
                    .checkpoint(json!({ "objects_seen": count }))
                    .await
                    .map_err(|error| error.to_string())?;
                self.wait_until_idle(context).await?;
                batch = Vec::with_capacity(INVENTORY_BATCH_SIZE);
            }
        }
        self.catalog.upsert_batch(&scan_id, batch).await?;
        self.catalog.finish_scan(&scan_id).await?;
        if let Some(state) = &self.state {
            for object in self.catalog.scan_objects(scan_id.clone()).await? {
                enqueue_verification(state, &self.catalog, object)
                    .await
                    .map_err(|error| format!("Could not enqueue object verification: {error:?}"))?;
            }
        }
        context
            .checkpoint(json!({ "objects_seen": count, "complete": true }))
            .await
            .map_err(|error| error.to_string())?;
        Ok(count)
    }

    async fn wait_until_idle(&self, context: &JobContext) -> Result<(), String> {
        let quiet_period = Duration::from_secs(self.idle_seconds);
        while !self.activity.is_idle_for(quiet_period) {
            if context.cancellation_requested() {
                return Err("Inventory job was cancelled".to_string());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
    }
}

fn parse_inventory_object(entry: &opendal::Entry) -> Option<InventoryObject> {
    let key = entry.path().trim_end_matches('/');
    let mut parts = key.split('/');
    let namespace = parts.next()?;
    let resource_id = parts.next()?;
    let filename = parts.next()?;
    if parts.next().is_some() || !filename.ends_with(".webp") {
        return None;
    }
    validate_namespace(namespace).ok()?;
    validate_resource_id(resource_id).ok()?;
    let slot = filename.strip_suffix(".webp")?.parse::<u8>().ok()?;
    if filename != format!("{slot:02}.webp")
        || crate::images::validation::validate_slot(slot).is_err()
    {
        return None;
    }
    let metadata = entry.metadata();
    Some(InventoryObject {
        key: key.to_string(),
        namespace: namespace.to_string(),
        resource_id: resource_id.to_string(),
        slot,
        size_bytes: metadata.content_length(),
        etag: metadata.etag().map(str::to_string),
        modified_at: metadata.last_modified().map(|value| value.to_string()),
    })
}
