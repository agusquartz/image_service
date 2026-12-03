use crate::{
    auth::require_auth,
    config::ProcessingPolicy,
    error::ApiError,
    images::{
        ImageKey, IncomingImage,
        multipart::stage_multipart_image,
        reduction::{
            DurableImageOutput, DurableJobContext, image_output_matches_policy,
            reduce_durable_image,
        },
        service,
    },
    state::AppState,
};
use axum::{
    Json,
    extract::{Multipart, Path, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use job_scheduler::{
    JobContext, JobFuture, JobHandler, JobOutcome, JobRecord, JobStatus, NewJob,
    TargetEnqueueResult, TargetJobMode,
};
use serde::Serialize;
use serde_json::{Value, json};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const IMAGE_JOB_QUEUE: &str = "image.processing";
const IMAGE_JOB_KIND: &str = "image.process.staged";
const IMAGE_PUBLICATION_QUEUE: &str = "image.publication";
const IMAGE_COPY_JOB_KIND: &str = "image.publish.copy_staged_result";
const IMAGE_CLEANUP_JOB_KIND: &str = "image.publish.verify_and_delete_staging";
const PUBLICATION_POLL_DELAY: Duration = Duration::from_millis(500);

enum ProcessDisposition {
    Reschedule,
    Complete(Value),
}

#[derive(Serialize)]
struct AcceptedImageJob {
    job_id: String,
    status: String,
    status_url: String,
    namespace: String,
    resource_id: String,
    slot: u8,
}

#[derive(Serialize)]
pub(crate) struct ImageJobStatus {
    job_id: String,
    status: String,
    attempts: u32,
    created_at_ms: u64,
    updated_at_ms: u64,
    namespace: String,
    resource_id: String,
    slot: u8,
    result: Option<Value>,
    error: Option<String>,
}

pub(crate) async fn create_image_job(
    State(state): State<AppState>,
    Path((namespace, resource_id, slot)): Path<(String, String, u8)>,
    headers: HeaderMap,
    multipart: Multipart,
) -> Result<Response, ApiError> {
    submit_image_job(
        state,
        namespace,
        resource_id,
        slot,
        headers,
        multipart,
        false,
    )
    .await
}

pub(crate) async fn replace_image_job(
    State(state): State<AppState>,
    Path((namespace, resource_id, slot)): Path<(String, String, u8)>,
    headers: HeaderMap,
    multipart: Multipart,
) -> Result<Response, ApiError> {
    submit_image_job(
        state,
        namespace,
        resource_id,
        slot,
        headers,
        multipart,
        true,
    )
    .await
}

async fn submit_image_job(
    state: AppState,
    namespace: String,
    resource_id: String,
    slot: u8,
    headers: HeaderMap,
    multipart: Multipart,
    replace_existing: bool,
) -> Result<Response, ApiError> {
    require_auth(&headers, state.write_auth, state.api_key.as_deref())?;
    let key = ImageKey::new(namespace, resource_id, slot)?;
    let policy = state.processing_policy_for(&key.namespace);
    let idempotency_key = parse_idempotency_key(&headers)?;
    let target_lock = state.async_resource_lock(&key.namespace, &key.resource_id);
    let _target_guard = target_lock.lock().await;

    if slot > state.max_slots {
        if !replace_existing {
            return Err(ApiError::BadRequest(format!(
                "cannot create slot {slot}: IMAGE_MAX_SLOTS is {}",
                state.max_slots
            )));
        }
        match state.store.stat(&key).await {
            Ok(_) => {}
            Err(ApiError::NotFound(_)) => {
                return Err(ApiError::BadRequest(format!(
                    "cannot create slot {slot}: IMAGE_MAX_SLOTS is {}",
                    state.max_slots
                )));
            }
            Err(error) => return Err(error),
        }
    }
    if !replace_existing && idempotency_key.is_none() {
        state.store.ensure_absent(&key).await?;
    }

    let admission = state.admit_staging_upload()?;
    let stage_id = uuid::Uuid::new_v4().to_string();
    let writer = state.store.open_staged_writer(&stage_id).await?;
    let incoming = match tokio::time::timeout(
        std::time::Duration::from_secs(state.upload_read_timeout_seconds),
        stage_multipart_image(multipart, policy.max_input_bytes, writer),
    )
    .await
    {
        Ok(Ok(incoming)) => incoming,
        Ok(Err(error)) => {
            let _ = state.store.delete_staged(&stage_id).await;
            return Err(error);
        }
        Err(_) => {
            let _ = state.store.delete_staged(&stage_id).await;
            return Err(ApiError::RequestTimeout(
                "Upload body read timed out".to_string(),
            ));
        }
    };
    drop(admission);
    let target = target_dedupe_key(&key);
    let request_fingerprint = format!(
        "{}:{}/{}/{}:{}",
        if replace_existing { "PUT" } else { "POST" },
        key.namespace,
        key.resource_id,
        key.slot,
        incoming.content_sha256
    );
    if let Some(idempotency_key) = &idempotency_key {
        match state
            .job_scheduler
            .store()
            .get_by_idempotency_key(idempotency_key.clone())
            .await
            .map_err(|error| ApiError::Internal(error.to_string()))?
        {
            Some(existing)
                if existing
                    .payload
                    .get("request_fingerprint")
                    .and_then(Value::as_str)
                    == Some(request_fingerprint.as_str()) =>
            {
                let _ = state.store.delete_staged(&stage_id).await;
                return accepted_response(&state, existing.id, key).await;
            }
            Some(_) => {
                let _ = state.store.delete_staged(&stage_id).await;
                return Err(ApiError::Conflict(
                    "Idempotency-Key was already used for a different image request".to_string(),
                ));
            }
            None => {}
        }
    }
    if !replace_existing && let Err(error) = state.store.ensure_absent(&key).await {
        let _ = state.store.delete_staged(&stage_id).await;
        return Err(error);
    }
    let mut payload = json!({
        "namespace":key.namespace,
        "resource_id":key.resource_id,
        "slot":key.slot,
        "replace_existing":replace_existing,
        "stage_id":stage_id,
        "source_bytes":incoming.source_bytes,
        "mime":incoming.mime,
        "request_fingerprint":request_fingerprint,
    });
    if let Some(idempotency_key) = idempotency_key {
        payload["idempotency_key"] = Value::String(idempotency_key);
    }

    let mut job = NewJob::system(IMAGE_JOB_QUEUE, IMAGE_JOB_KIND, payload);
    job.dedupe_key = Some(target);
    job.policy_snapshot =
        serde_json::to_value(&policy).map_err(|error| ApiError::Internal(error.to_string()))?;
    job.priority = 50;
    job.max_attempts = 5;

    let enqueue = state
        .job_scheduler
        .store()
        .enqueue_targeted(
            job,
            if replace_existing {
                TargetJobMode::Supersede
            } else {
                TargetJobMode::CreateOnly
            },
            state.async_image_max_jobs,
            state.async_image_max_bytes,
            incoming.source_bytes as u64,
        )
        .await
        .map_err(|error| ApiError::Internal(error.to_string()));

    let enqueue = match enqueue {
        Ok(result) => result,
        Err(error) => {
            let _ = state.store.delete_staged(&stage_id).await;
            return Err(error);
        }
    };

    let job_id = match enqueue {
        TargetEnqueueResult::Enqueued {
            id,
            superseded_stage_id,
            superseded_was_running,
        } => {
            if !superseded_was_running && let Some(previous_stage) = superseded_stage_id {
                let _ = state.store.delete_staged(&previous_stage).await;
            }
            id
        }
        TargetEnqueueResult::ExistingIdempotent(id) => {
            let _ = state.store.delete_staged(&stage_id).await;
            id
        }
        TargetEnqueueResult::ActiveConflict(_) => {
            let _ = state.store.delete_staged(&stage_id).await;
            return Err(ApiError::Conflict(
                "An image creation job already owns this slot".to_string(),
            ));
        }
        TargetEnqueueResult::IdempotencyConflict => {
            let _ = state.store.delete_staged(&stage_id).await;
            return Err(ApiError::Conflict(
                "Idempotency-Key was already used for a different image request".to_string(),
            ));
        }
        TargetEnqueueResult::CapacityExceeded => {
            let _ = state.store.delete_staged(&stage_id).await;
            return Err(ApiError::ServiceUnavailable(
                "Asynchronous image queue capacity is exhausted".to_string(),
            ));
        }
    };

    accepted_response(&state, job_id, key).await
}

async fn accepted_response(
    state: &AppState,
    job_id: String,
    key: ImageKey,
) -> Result<Response, ApiError> {
    let job = state
        .job_scheduler
        .store()
        .get(job_id.clone())
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?
        .ok_or_else(|| ApiError::Internal("Accepted image job was not persisted".into()))?;
    let status_url = format!("/api/image-jobs/{job_id}");
    let body = AcceptedImageJob {
        job_id,
        status: image_job_status(&job),
        status_url: status_url.clone(),
        namespace: key.namespace,
        resource_id: key.resource_id,
        slot: key.slot,
    };
    let mut response = (StatusCode::ACCEPTED, Json(body)).into_response();
    response.headers_mut().insert(
        header::LOCATION,
        HeaderValue::from_str(&status_url)
            .map_err(|error| ApiError::Internal(error.to_string()))?,
    );
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("2"));
    Ok(response)
}

pub(crate) async fn get_image_job_status(
    State(state): State<AppState>,
    Path(job_id): Path<String>,
    headers: HeaderMap,
) -> Result<Json<ImageJobStatus>, ApiError> {
    require_auth(&headers, state.write_auth, state.api_key.as_deref())?;
    let job = state
        .job_scheduler
        .store()
        .get(job_id)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?
        .filter(|job| job.kind == IMAGE_JOB_KIND)
        .ok_or_else(|| ApiError::NotFound("Image job not found".to_string()))?;
    let payload = &job.payload;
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
        .unwrap_or_default() as u8;
    let status = image_job_status(&job);
    Ok(Json(ImageJobStatus {
        job_id: job.id,
        status,
        attempts: job.attempts,
        created_at_ms: epoch_ms(job.created_at),
        updated_at_ms: epoch_ms(job.updated_at),
        namespace,
        resource_id,
        slot,
        result: job.result,
        error: job.last_error,
    }))
}

fn image_job_status(job: &JobRecord) -> String {
    if job.status == JobStatus::Cancelled
        && job
            .last_error
            .as_deref()
            .is_some_and(|error| error.contains("superseded"))
    {
        "superseded".to_string()
    } else if job.status == JobStatus::Pending
        && job.progress.get("stage").and_then(Value::as_str) == Some("publishing")
    {
        "publishing".to_string()
    } else {
        match job.status {
            JobStatus::Pending => "queued",
            JobStatus::Running => "processing",
            JobStatus::RetryWait => "retry_wait",
            JobStatus::Succeeded => "succeeded",
            JobStatus::Failed => "failed",
            JobStatus::Cancelled => "cancelled",
        }
        .to_string()
    }
}

pub(crate) async fn register_jobs(state: &AppState) -> Result<(), String> {
    state
        .job_scheduler
        .register_handler(
            IMAGE_JOB_KIND,
            std::sync::Arc::new(ImageProcessingHandler {
                state: state.clone(),
            }),
        )
        .await
        .map_err(|error| error.to_string())?;
    state
        .job_scheduler
        .register_handler(
            IMAGE_COPY_JOB_KIND,
            std::sync::Arc::new(ImageResultCopyHandler {
                state: state.clone(),
            }),
        )
        .await
        .map_err(|error| error.to_string())?;
    state
        .job_scheduler
        .register_handler(
            IMAGE_CLEANUP_JOB_KIND,
            std::sync::Arc::new(ImageResultCleanupHandler {
                state: state.clone(),
            }),
        )
        .await
        .map_err(|error| error.to_string())?;
    cleanup_unreferenced_staging(state).await
}

pub(crate) async fn cancel_target_for_sync_mutation(
    state: &AppState,
    key: &ImageKey,
) -> Result<(), ApiError> {
    let target = target_dedupe_key(key);
    let cancelled = state
        .job_scheduler
        .store()
        .cancel_target(target)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?;
    if let Some((stage_id, was_running)) = cancelled
        && !was_running
    {
        state.store.delete_staged(&stage_id).await?;
    }
    Ok(())
}

pub(crate) async fn cancel_resource_for_sync_delete(
    state: &AppState,
    namespace: &str,
    resource_id: &str,
) -> Result<(), ApiError> {
    let store = state.job_scheduler.store();
    for status in [JobStatus::Pending, JobStatus::Running, JobStatus::RetryWait] {
        let jobs = store
            .list(Some(IMAGE_JOB_QUEUE.to_string()), Some(status), 1000)
            .await
            .map_err(|error| ApiError::Internal(error.to_string()))?;
        for job in jobs {
            if job.payload.get("namespace").and_then(Value::as_str) != Some(namespace)
                || job.payload.get("resource_id").and_then(Value::as_str) != Some(resource_id)
            {
                continue;
            }
            if let Some(target) = job.dedupe_key
                && let Some((stage_id, false)) = store
                    .cancel_target(target)
                    .await
                    .map_err(|error| ApiError::Internal(error.to_string()))?
            {
                state.store.delete_staged(&stage_id).await?;
            }
        }
    }
    Ok(())
}

struct ImageProcessingHandler {
    state: AppState,
}

impl JobHandler for ImageProcessingHandler {
    fn execute<'a>(&'a self, context: JobContext) -> JobFuture<'a> {
        Box::pin(async move {
            match self.process(&context).await {
                Ok(ProcessDisposition::Complete(result)) => JobOutcome::Succeeded(result),
                Ok(ProcessDisposition::Reschedule) => JobOutcome::Reschedule {
                    delay: PUBLICATION_POLL_DELAY,
                },
                Err((message, retryable)) => JobOutcome::Failed { message, retryable },
            }
        })
    }

    fn run_during_foreground_activity(&self) -> bool {
        true
    }

    fn after_terminal<'a>(
        &'a self,
        job: &'a JobRecord,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            if let Some(stage_id) = job.payload.get("stage_id").and_then(Value::as_str)
                && let Err(error) = self.state.store.delete_staged(stage_id).await
            {
                tracing::warn!(job_id=%job.id, error=?error, "could not remove terminal image-job staging object");
            }
            if let Some(stage_key) = job.progress.get("output_stage_key").and_then(Value::as_str)
                && let Err(error) = self
                    .state
                    .store
                    .delete_worker_result_staging(stage_key)
                    .await
            {
                tracing::warn!(job_id=%job.id, error=?error, "could not remove terminal image-result staging object");
            }
        })
    }
}

impl ImageProcessingHandler {
    async fn process(&self, context: &JobContext) -> Result<ProcessDisposition, (String, bool)> {
        let payload = &context.job.payload;
        let namespace = required_text(payload, "namespace")?;
        let resource_id = required_text(payload, "resource_id")?;
        let slot = payload
            .get("slot")
            .and_then(Value::as_u64)
            .filter(|slot| *slot <= u8::MAX as u64)
            .ok_or_else(|| ("Invalid image slot in job payload".to_string(), false))?
            as u8;
        let stage_id = required_text(payload, "stage_id")?;
        let source_bytes = payload
            .get("source_bytes")
            .and_then(Value::as_u64)
            .ok_or_else(|| ("Invalid source size in job payload".to_string(), false))?;
        let mime = payload
            .get("mime")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let key = ImageKey::new(namespace.clone(), resource_id.clone(), slot)
            .map_err(|error| (format!("{error:?}"), false))?;
        let policy: ProcessingPolicy = serde_json::from_value(context.job.policy_snapshot.clone())
            .map_err(|error| (format!("Invalid policy snapshot: {error}"), false))?;

        if job_cancelled(context, &self.state).await? {
            return Ok(ProcessDisposition::Complete(json!({"status":"superseded"})));
        }

        if context.job.progress.get("stage").and_then(Value::as_str) == Some("publishing")
            && let Some(output_stage_key) = context
                .job
                .progress
                .get("output_stage_key")
                .and_then(Value::as_str)
        {
            return self
                .wait_for_publication(context, &key, &policy, output_stage_key)
                .await;
        }

        let admission = self
            .state
            .admit_upload(policy.max_input_bytes)
            .map_err(|error| (format!("{error:?}"), true))?;
        let source = self
            .state
            .store
            .read_staged(&stage_id)
            .await
            .map_err(|error| (format!("Could not read staged image: {error:?}"), true))?;
        if source.len() as u64 != source_bytes || source.len() > policy.max_input_bytes {
            return Err((
                "Staged image size does not match its accepted metadata".into(),
                false,
            ));
        }
        let output_stage_key = format!(
            "__image_worker_results/{}/{}/output.webp",
            context.job.id, context.job.attempts
        );
        self.state
            .store
            .delete_worker_result_staging(&output_stage_key)
            .await
            .map_err(classify_api_error)?;
        context
            .checkpoint(json!({
                "stage":"processing",
                "source_bytes":source_bytes,
                "output_stage_key":output_stage_key
            }))
            .await
            .map_err(|error| (error.to_string(), true))?;
        let reduced = reduce_durable_image(
            &self.state,
            IncomingImage {
                bytes: source.into(),
                mime,
            },
            admission,
            &policy,
            DurableJobContext {
                job_id: &context.job.id,
                generation: u64::from(context.job.attempts),
                output_stage_key: &output_stage_key,
            },
        )
        .await
        .map_err(classify_api_error)?;

        let output_stage_key: String = match reduced {
            #[cfg(feature = "workers")]
            DurableImageOutput::Worker(output) => {
                let output_size = output.reference.size_bytes.unwrap_or_default();
                if !image_output_matches_policy(
                    &output.media_type,
                    &output.metadata,
                    output_size,
                    policy.max_output_bytes,
                    policy.output_width,
                    policy.output_height,
                ) {
                    return Err((
                        "Worker output violates the image processing policy".into(),
                        false,
                    ));
                }
                let staged = self
                    .state
                    .store
                    .stat_worker_result_staging(&output.reference.key)
                    .await
                    .map_err(classify_api_error)?;
                if Some(staged.content_length) != output.reference.size_bytes {
                    return Err((
                        "Worker result staging size does not match its report".into(),
                        false,
                    ));
                }
                output.reference.key
            }
            #[cfg(feature = "image-inprocess")]
            DurableImageOutput::Local(output) => {
                if !image_output_matches_policy(
                    &output.media_type,
                    &output.metadata,
                    output.bytes.len() as u64,
                    policy.max_output_bytes,
                    policy.output_width,
                    policy.output_height,
                ) {
                    return Err((
                        "Local image output violates the configured image policy".into(),
                        false,
                    ));
                }
                self.state
                    .store
                    .write_worker_result_staging(&output_stage_key, output.bytes)
                    .await
                    .map_err(classify_api_error)?;
                output_stage_key
            }
        };
        let staged = self
            .state
            .store
            .stat_worker_result_staging(&output_stage_key)
            .await
            .map_err(classify_api_error)?;
        if staged.content_length == 0 || staged.content_length > policy.max_output_bytes as u64 {
            return Err((
                "Staged image output violates the configured byte limit".into(),
                false,
            ));
        }
        context
            .checkpoint(json!({
                "stage":"publishing",
                "output_stage_key":output_stage_key,
                "output_bytes":staged.content_length
            }))
            .await
            .map_err(|error| (error.to_string(), true))?;
        self.wait_for_publication(context, &key, &policy, &output_stage_key)
            .await
    }

    async fn wait_for_publication(
        &self,
        context: &JobContext,
        key: &ImageKey,
        policy: &ProcessingPolicy,
        output_stage_key: &str,
    ) -> Result<ProcessDisposition, (String, bool)> {
        let dedupe_key = format!("image-publish-copy:{}", context.job.id);
        let jobs = self.state.job_scheduler.store();
        let copy_job = match jobs
            .get_by_dedupe_key(dedupe_key.clone())
            .await
            .map_err(|error| (error.to_string(), true))?
        {
            Some(job) => job,
            None => {
                let output_size = self
                    .state
                    .store
                    .stat_worker_result_staging(output_stage_key)
                    .await
                    .map_err(classify_api_error)?
                    .content_length;
                let mut copy = NewJob::system(
                    IMAGE_PUBLICATION_QUEUE,
                    IMAGE_COPY_JOB_KIND,
                    json!({
                        "root_job_id":context.job.id,
                        "stage_key":output_stage_key,
                        "namespace":key.namespace,
                        "resource_id":key.resource_id,
                        "slot":key.slot,
                        "replace_existing":context.job.payload.get("replace_existing").and_then(Value::as_bool).unwrap_or(false),
                        "expected_size":output_size,
                        "policy":policy,
                    }),
                );
                copy.dedupe_key = Some(dedupe_key.clone());
                copy.priority = 20;
                copy.max_attempts = 20;
                let id = jobs
                    .enqueue(copy)
                    .await
                    .map_err(|error| (error.to_string(), true))?;
                jobs.get(id)
                    .await
                    .map_err(|error| (error.to_string(), true))?
                    .ok_or_else(|| {
                        (
                            "Publication copy job disappeared after enqueue".into(),
                            true,
                        )
                    })?
            }
        };

        context
            .checkpoint(json!({
                "stage":"publishing",
                "output_stage_key":output_stage_key,
                "copy_job_id":copy_job.id,
                "output_bytes":copy_job.payload.get("expected_size").and_then(Value::as_u64)
            }))
            .await
            .map_err(|error| (error.to_string(), true))?;

        match copy_job.status {
            JobStatus::Pending | JobStatus::Running | JobStatus::RetryWait => {
                return Ok(ProcessDisposition::Reschedule);
            }
            JobStatus::Failed | JobStatus::Cancelled => {
                return Err((
                    copy_job
                        .last_error
                        .unwrap_or_else(|| "Image publication copy failed".into()),
                    false,
                ));
            }
            JobStatus::Succeeded => {}
        }
        let cleanup_job_id = copy_job
            .result
            .as_ref()
            .and_then(|result| result.get("cleanup_job_id"))
            .and_then(Value::as_str)
            .ok_or_else(|| {
                (
                    "Publication copy completed without a cleanup job".into(),
                    true,
                )
            })?;
        let cleanup_job = jobs
            .get(cleanup_job_id.to_string())
            .await
            .map_err(|error| (error.to_string(), true))?
            .ok_or_else(|| ("Publication cleanup job disappeared".into(), true))?;
        match cleanup_job.status {
            JobStatus::Pending | JobStatus::Running | JobStatus::RetryWait => {
                return Ok(ProcessDisposition::Reschedule);
            }
            JobStatus::Failed | JobStatus::Cancelled => {
                return Err((
                    cleanup_job
                        .last_error
                        .unwrap_or_else(|| "Image publication cleanup failed".into()),
                    false,
                ));
            }
            JobStatus::Succeeded => {}
        }

        let relative = service::relative_image_url(key);
        Ok(ProcessDisposition::Complete(json!({
            "status":"succeeded",
            "image_url":service::public_image_url(&self.state,&relative),
            "size_bytes":copy_job.payload.get("expected_size").and_then(Value::as_u64),
            "namespace":key.namespace,
            "resource_id":key.resource_id,
            "slot":key.slot
        })))
    }
}

struct ImageResultCopyHandler {
    state: AppState,
}

impl JobHandler for ImageResultCopyHandler {
    fn execute<'a>(&'a self, context: JobContext) -> JobFuture<'a> {
        Box::pin(async move {
            match self.copy_and_enqueue_cleanup(&context).await {
                Ok(result) => JobOutcome::Succeeded(result),
                Err((message, retryable)) => JobOutcome::Failed { message, retryable },
            }
        })
    }

    fn run_during_foreground_activity(&self) -> bool {
        true
    }
}

impl ImageResultCopyHandler {
    async fn copy_and_enqueue_cleanup(
        &self,
        context: &JobContext,
    ) -> Result<Value, (String, bool)> {
        let payload = &context.job.payload;
        let root_job_id = required_text(payload, "root_job_id")?;
        let root = self
            .state
            .job_scheduler
            .store()
            .get(root_job_id.clone())
            .await
            .map_err(|error| (error.to_string(), true))?
            .ok_or_else(|| ("Parent image job no longer exists".into(), false))?;
        if matches!(root.status, JobStatus::Cancelled | JobStatus::Failed) {
            return Err(("Parent image job was cancelled or failed".into(), false));
        }
        let stage_key = required_text(payload, "stage_key")?;
        let namespace = required_text(payload, "namespace")?;
        let resource_id = required_text(payload, "resource_id")?;
        let slot = payload
            .get("slot")
            .and_then(Value::as_u64)
            .filter(|slot| (1..=u8::MAX as u64).contains(slot))
            .ok_or_else(|| ("Invalid target slot in image publication job".into(), false))?
            as u8;
        let replace_existing = payload
            .get("replace_existing")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let expected_size = payload
            .get("expected_size")
            .and_then(Value::as_u64)
            .filter(|size| *size > 0)
            .ok_or_else(|| {
                (
                    "Invalid staged output size in publication job".into(),
                    false,
                )
            })?;
        let policy: ProcessingPolicy = serde_json::from_value(
            payload
                .get("policy")
                .cloned()
                .ok_or_else(|| ("Missing processing policy in publication job".into(), false))?,
        )
        .map_err(|error| (format!("Invalid publication policy: {error}"), false))?;
        if expected_size > policy.max_output_bytes as u64 {
            return Err(("Staged image output exceeds its saved policy".into(), false));
        }
        let key = ImageKey::new(namespace, resource_id, slot)
            .map_err(|error| (format!("{error:?}"), false))?;
        let resource_lock = self
            .state
            .async_resource_lock(&key.namespace, &key.resource_id);
        let _resource_guard = resource_lock.lock().await;
        let root = self
            .state
            .job_scheduler
            .store()
            .get(root_job_id.clone())
            .await
            .map_err(|error| (error.to_string(), true))?
            .ok_or_else(|| ("Parent image job no longer exists".into(), false))?;
        if root.status == JobStatus::Cancelled || root.cancel_requested {
            return Err((
                "Parent image job was superseded before publication".into(),
                false,
            ));
        }
        let operation = self.state.store.begin_operation(&key).await;
        let method = if replace_existing { "PUT" } else { "POST" };
        let mutation_id = crate::storage_usage::begin_http_mutation(&self.state, &key, method)
            .await
            .map_err(classify_api_error)?;
        let metadata = match self
            .state
            .store
            .copy_worker_result_to_image(
                &stage_key,
                &key,
                replace_existing,
                self.state.max_slots,
                &operation,
            )
            .await
        {
            Ok((_, metadata)) if metadata.content_length == expected_size => metadata,
            Ok(_) => {
                crate::storage_usage::queue_mutation_recovery(
                    &self.state,
                    mutation_id,
                    method,
                    &key.namespace,
                    &key.resource_id,
                    Some(key.slot),
                )
                .await;
                return Err((
                    "Storage copy returned an unexpected image size".into(),
                    false,
                ));
            }
            Err(error) => {
                crate::storage_usage::queue_mutation_recovery(
                    &self.state,
                    mutation_id,
                    method,
                    &key.namespace,
                    &key.resource_id,
                    Some(key.slot),
                )
                .await;
                return Err(classify_api_error(error));
            }
        };
        crate::storage_usage::complete_http_mutation(
            &self.state,
            mutation_id,
            &key.namespace,
            &key.resource_id,
            Some(key.slot),
            Some(&policy),
            Some(&metadata),
        )
        .await
        .map_err(classify_api_error)?;

        let dedupe_key = format!("image-publish-cleanup:{root_job_id}");
        let jobs = self.state.job_scheduler.store();
        let cleanup = if let Some(existing) = jobs
            .get_by_dedupe_key(dedupe_key.clone())
            .await
            .map_err(|error| (error.to_string(), true))?
        {
            existing
        } else {
            let mut cleanup = NewJob::system(
                IMAGE_PUBLICATION_QUEUE,
                IMAGE_CLEANUP_JOB_KIND,
                json!({
                    "stage_key":stage_key,
                    "namespace":key.namespace,
                    "resource_id":key.resource_id,
                    "slot":key.slot,
                    "expected_size":expected_size
                }),
            );
            cleanup.dedupe_key = Some(dedupe_key);
            cleanup.dependencies = vec![context.job.id.clone()];
            cleanup.priority = 10;
            cleanup.max_attempts = 20;
            let id = jobs
                .enqueue(cleanup)
                .await
                .map_err(|error| (error.to_string(), true))?;
            jobs.get(id)
                .await
                .map_err(|error| (error.to_string(), true))?
                .ok_or_else(|| ("Cleanup job disappeared after enqueue".into(), true))?
        };
        Ok(json!({"cleanup_job_id":cleanup.id}))
    }
}

struct ImageResultCleanupHandler {
    state: AppState,
}

impl JobHandler for ImageResultCleanupHandler {
    fn execute<'a>(&'a self, context: JobContext) -> JobFuture<'a> {
        Box::pin(async move {
            match self.verify_and_cleanup(&context).await {
                Ok(result) => JobOutcome::Succeeded(result),
                Err((message, retryable)) => JobOutcome::Failed { message, retryable },
            }
        })
    }

    fn run_during_foreground_activity(&self) -> bool {
        true
    }
}

impl ImageResultCleanupHandler {
    async fn verify_and_cleanup(&self, context: &JobContext) -> Result<Value, (String, bool)> {
        let payload = &context.job.payload;
        let stage_key = required_text(payload, "stage_key")?;
        let namespace = required_text(payload, "namespace")?;
        let resource_id = required_text(payload, "resource_id")?;
        let slot = payload
            .get("slot")
            .and_then(Value::as_u64)
            .filter(|slot| (1..=u8::MAX as u64).contains(slot))
            .ok_or_else(|| ("Invalid target slot in cleanup job".into(), false))?
            as u8;
        let expected_size = payload
            .get("expected_size")
            .and_then(Value::as_u64)
            .filter(|size| *size > 0)
            .ok_or_else(|| ("Invalid expected size in cleanup job".into(), false))?;
        let key = ImageKey::new(namespace, resource_id, slot)
            .map_err(|error| (format!("{error:?}"), false))?;
        let metadata = self
            .state
            .store
            .verify_and_delete_worker_result_staging(&stage_key, &key, expected_size)
            .await
            .map_err(classify_api_error)?;
        Ok(json!({"published_size":metadata.content_length,"verified":true,"staging_deleted":true}))
    }
}

async fn job_cancelled(context: &JobContext, state: &AppState) -> Result<bool, (String, bool)> {
    if context.cancellation_requested() {
        return Ok(true);
    }
    state
        .job_scheduler
        .store()
        .cancellation_requested(context.job.id.clone())
        .await
        .map_err(|error| (error.to_string(), true))
}

fn required_text(payload: &Value, field: &str) -> Result<String, (String, bool)> {
    payload
        .get(field)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| (format!("Invalid {field} in image job"), false))
}

fn classify_api_error(error: ApiError) -> (String, bool) {
    match error {
        ApiError::UnsupportedMediaType(message)
        | ApiError::UnprocessableEntity(message)
        | ApiError::BadRequest(message)
        | ApiError::Conflict(message)
        | ApiError::PreconditionFailed(message)
        | ApiError::PayloadTooLarge(message) => (message, false),
        ApiError::ChecksumMismatch => ("The upload checksum did not match".to_string(), false),
        ApiError::ServiceUnavailable(message) => (message, true),
        ApiError::Storage(_) | ApiError::Internal(_) => (
            "Temporary image processing or storage failure".to_string(),
            true,
        ),
        ApiError::NotFound(_) => ("The target image was not found".to_string(), false),
        ApiError::RequestTimeout(_) => ("Image processing timed out".to_string(), false),
        ApiError::Unauthorized => ("The job is not authorized".to_string(), false),
        ApiError::RateLimited(_) => ("The job was rate limited".to_string(), true),
        ApiError::NotImplemented(_) => {
            ("The requested operation is unsupported".to_string(), false)
        }
    }
}

fn target_dedupe_key(key: &ImageKey) -> String {
    format!(
        "async-image:{}/{}/{}",
        key.namespace, key.resource_id, key.slot
    )
}

fn parse_idempotency_key(headers: &HeaderMap) -> Result<Option<String>, ApiError> {
    let Some(value) = headers.get("idempotency-key") else {
        return Ok(None);
    };
    let value = value
        .to_str()
        .map_err(|_| ApiError::BadRequest("Idempotency-Key must be valid ASCII".into()))?;
    if value.is_empty() || value.len() > 128 || !value.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(ApiError::BadRequest(
            "Idempotency-Key must contain 1 to 128 visible ASCII characters".into(),
        ));
    }
    Ok(Some(value.to_owned()))
}

fn epoch_ms(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

async fn cleanup_unreferenced_staging(state: &AppState) -> Result<(), String> {
    let store = state.job_scheduler.store();
    let mut referenced = std::collections::HashSet::new();
    let mut active_scan_complete = true;
    for status in [JobStatus::Pending, JobStatus::Running, JobStatus::RetryWait] {
        let jobs = store
            .list(None, Some(status), 1000)
            .await
            .map_err(|error| error.to_string())?;
        if jobs.len() == 1000 {
            active_scan_complete = false;
        }
        for job in jobs {
            if let Some(stage_id) = job.payload.get("stage_id").and_then(Value::as_str) {
                referenced.insert(stage_id.to_owned());
            }
            if let Some(stage_key) = job
                .progress
                .get("output_stage_key")
                .and_then(Value::as_str)
                .or_else(|| job.payload.get("stage_key").and_then(Value::as_str))
            {
                referenced.insert(stage_key.to_owned());
            }
        }
    }
    if !active_scan_complete {
        tracing::warn!(
            "skipping orphan staging cleanup because active jobs exceeded the scan limit"
        );
        return Ok(());
    }
    for stage_id in state
        .store
        .list_staged_ids()
        .await
        .map_err(|error| format!("Could not list staged uploads: {error:?}"))?
    {
        if !referenced.contains(&stage_id) {
            state
                .store
                .delete_staged(&stage_id)
                .await
                .map_err(|error| format!("Could not remove orphaned staged upload: {error:?}"))?;
        }
    }
    for stage_key in state
        .store
        .list_worker_result_staging()
        .await
        .map_err(|error| format!("Could not list worker result staging: {error:?}"))?
    {
        if !referenced.contains(&stage_key) {
            state
                .store
                .delete_worker_result_staging(&stage_key)
                .await
                .map_err(|error| format!("Could not remove orphan worker result: {error:?}"))?;
        }
    }
    Ok(())
}
