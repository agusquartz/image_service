use crate::images::reduction::webp_dimensions;
use crate::{error::ApiError, state::AppState};

use axum::{
    Json,
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use processor_contract::ProcessingRequest;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::sync::{Mutex, Notify, oneshot};
use uuid::Uuid;
use worker_protocol::{
    JobAssignment, JobOutcome, PROTOCOL_VERSION, StorageRef, WorkerCapability, WorkerRegistration,
    WorkerResultMetadata,
};

#[derive(Clone)]
pub(crate) struct WorkerDispatcher {
    enabled: bool,
    token: Option<Arc<[u8]>>,
    timeout: Duration,
    pending_capacity: usize,
    shared: Arc<Shared>,
}

struct Shared {
    state: Mutex<DispatcherState>,
    notify: Notify,
}

#[derive(Default)]
struct DispatcherState {
    workers: HashMap<String, WorkerRecord>,
    pending: VecDeque<QueuedWork>,
    in_flight: HashMap<String, InFlightWork>,
}

struct WorkerRecord {
    capabilities: Vec<WorkerCapability>,
    max_in_flight: u32,
    in_flight: u32,
    last_seen: SystemTime,
}

struct QueuedWork {
    assignment: JobAssignment,
    source: Bytes,
    max_output_bytes: usize,
    max_width: u32,
    max_height: u32,
    result: oneshot::Sender<Result<RemoteProcessingOutput, RemoteFailure>>,
}

struct InFlightWork {
    worker_id: String,
    job_id: String,
    generation: u64,
    source: Bytes,
    max_output_bytes: usize,
    max_width: u32,
    max_height: u32,
    output_key: String,
    result: oneshot::Sender<Result<RemoteProcessingOutput, RemoteFailure>>,
}

#[derive(Debug)]
pub(crate) struct RemoteFailure {
    pub message: String,
    pub retryable: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct RemoteProcessingOutput {
    pub reference: StorageRef,
    pub media_type: String,
    pub metadata: serde_json::Value,
}

#[derive(Deserialize)]
pub(crate) struct WorkerPoll {
    pub worker_id: String,
}

impl WorkerDispatcher {
    pub(crate) fn new(
        enabled: bool,
        token: Option<String>,
        timeout_seconds: u64,
        pending_capacity: usize,
    ) -> Self {
        Self {
            enabled,
            token: token.map(|token| Arc::<[u8]>::from(token.into_bytes())),
            timeout: Duration::from_secs(timeout_seconds),
            pending_capacity,
            shared: Arc::new(Shared {
                state: Mutex::new(DispatcherState::default()),
                notify: Notify::new(),
            }),
        }
    }

    pub(crate) fn enabled(&self) -> bool {
        self.enabled
    }

    pub(crate) fn authorize(&self, headers: &HeaderMap) -> bool {
        let Some(expected) = &self.token else {
            return false;
        };
        let Some(value) = headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
        else {
            return false;
        };
        use subtle::ConstantTimeEq;
        expected.as_ref().ct_eq(value.as_bytes()).into()
    }

    pub(crate) async fn register(&self, registration: WorkerRegistration) -> Result<(), ApiError> {
        if registration.protocol_version != PROTOCOL_VERSION {
            return Err(ApiError::BadRequest(format!(
                "Unsupported worker protocol version {}; Core requires {}",
                registration.protocol_version, PROTOCOL_VERSION
            )));
        }
        if registration.worker_id.is_empty()
            || registration.worker_id.len() > 128
            || !registration
                .worker_id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            || registration.max_in_flight == 0
            || registration.max_in_flight > 1024
            || registration.capabilities.is_empty()
        {
            return Err(ApiError::BadRequest(
                "Invalid worker registration".to_string(),
            ));
        }

        let mut state = self.shared.state.lock().await;
        if let Some(existing) = state.workers.get(&registration.worker_id)
            && existing.in_flight > 0
            && existing.last_seen.elapsed().unwrap_or_default() < self.timeout
        {
            return Err(ApiError::Conflict(
                "A live worker already uses this worker_id".to_string(),
            ));
        }
        state.workers.insert(
            registration.worker_id,
            WorkerRecord {
                capabilities: registration.capabilities,
                max_in_flight: registration.max_in_flight,
                in_flight: 0,
                last_seen: SystemTime::now(),
            },
        );
        drop(state);
        self.shared.notify.notify_one();
        Ok(())
    }

    pub(crate) async fn heartbeat(&self, worker_id: &str) -> Result<(), ApiError> {
        let mut state = self.shared.state.lock().await;
        let worker = state
            .workers
            .get_mut(worker_id)
            .ok_or(ApiError::Unauthorized)?;
        worker.last_seen = SystemTime::now();
        Ok(())
    }

    pub(crate) async fn next_assignment(
        &self,
        worker_id: &str,
    ) -> Result<Option<JobAssignment>, ApiError> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let notified = self.shared.notify.notified();
            {
                let mut state = self.shared.state.lock().await;
                let worker = state.workers.get(worker_id).ok_or(ApiError::Unauthorized)?;
                let worker_available = worker.in_flight < worker.max_in_flight;
                let capabilities = worker.capabilities.clone();
                state
                    .workers
                    .get_mut(worker_id)
                    .expect("registered worker exists")
                    .last_seen = SystemTime::now();
                if worker_available
                    && let Some(index) = state
                        .pending
                        .iter()
                        .position(|work| capabilities.contains(&work.assignment.capability))
                {
                    let work = state.pending.remove(index).expect("pending index exists");
                    let assignment_id = work.assignment.assignment_id.clone();
                    let assignment = work.assignment;
                    let output_key = assignment.output.key.clone();
                    state
                        .workers
                        .get_mut(worker_id)
                        .expect("registered worker exists")
                        .in_flight += 1;
                    state.in_flight.insert(
                        assignment_id,
                        InFlightWork {
                            worker_id: worker_id.to_string(),
                            job_id: assignment.job_id.clone(),
                            generation: assignment.generation,
                            source: work.source,
                            max_output_bytes: work.max_output_bytes,
                            max_width: work.max_width,
                            max_height: work.max_height,
                            output_key,
                            result: work.result,
                        },
                    );
                    if !state.pending.is_empty() {
                        self.shared.notify.notify_one();
                    }
                    return Ok(Some(assignment));
                }
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return Ok(None);
            }
        }
    }

    pub(crate) async fn input(&self, worker_id: &str, assignment_id: &str) -> Option<Bytes> {
        let state = self.shared.state.lock().await;
        state
            .in_flight
            .get(assignment_id)
            .filter(|work| work.worker_id == worker_id)
            .map(|work| work.source.clone())
    }

    pub(crate) async fn complete(
        &self,
        worker_id: &str,
        assignment_id: &str,
        metadata: WorkerResultMetadata,
    ) -> Result<(), ApiError> {
        if metadata.protocol_version != PROTOCOL_VERSION || metadata.assignment_id != assignment_id
        {
            return Err(ApiError::BadRequest(
                "Worker result does not match its assignment".to_string(),
            ));
        }
        let mut state = self.shared.state.lock().await;
        let valid = state.in_flight.get(assignment_id).is_some_and(|work| {
            work.worker_id == worker_id
                && work.job_id == metadata.job_id
                && work.generation == metadata.generation
        });
        if !valid {
            return Err(ApiError::Conflict(
                "Worker result is stale or belongs to another assignment".to_string(),
            ));
        }
        let work = state
            .in_flight
            .remove(assignment_id)
            .ok_or_else(|| ApiError::NotFound("Worker assignment expired".to_string()))?;
        let Some(worker) = state.workers.get_mut(worker_id) else {
            return Err(ApiError::Unauthorized);
        };
        worker.in_flight = worker.in_flight.saturating_sub(1);
        worker.last_seen = SystemTime::now();

        let outcome = match metadata.outcome {
            JobOutcome::Failed {
                error_code,
                retryable,
            } => Err(RemoteFailure {
                message: error_code,
                retryable,
            }),
            JobOutcome::Succeeded { output: reference } => {
                let media_type = metadata.media_type.unwrap_or_default();
                let dimensions = webp_dimensions(&metadata.metadata);
                let expected_sha = reference.sha256.as_deref().unwrap_or_default();
                if reference.storage_id != "primary"
                    || reference.key != work.output_key
                    || reference
                        .size_bytes
                        .is_none_or(|size| size == 0 || size > work.max_output_bytes as u64)
                    || expected_sha.len() != 64
                    || !expected_sha.bytes().all(|byte| byte.is_ascii_hexdigit())
                    || media_type.is_empty()
                    || media_type != "image/webp"
                    || dimensions.is_none_or(|(width, height)| {
                        width > work.max_width || height > work.max_height
                    })
                {
                    Err(RemoteFailure {
                        message: "Worker returned invalid output metadata or size".into(),
                        retryable: false,
                    })
                } else {
                    Ok(RemoteProcessingOutput {
                        reference,
                        media_type,
                        metadata: metadata.metadata,
                    })
                }
            }
        };
        let _ = work.result.send(outcome);
        drop(state);
        self.shared.notify.notify_one();
        Ok(())
    }

    pub(crate) async fn dispatch_image(
        &self,
        job_id: &str,
        generation: u64,
        output_stage_key: &str,
        request: ProcessingRequest,
    ) -> Result<Option<RemoteProcessingOutput>, RemoteFailure> {
        if !self.enabled {
            return Ok(None);
        }
        let mut state = self.shared.state.lock().await;
        let capable_worker = state.workers.values().any(|worker| {
            worker.capabilities.contains(&WorkerCapability::Image)
                && worker.last_seen.elapsed().unwrap_or_default() < self.timeout
        });
        if !capable_worker || state.pending.len() >= self.pending_capacity {
            return Ok(None);
        }

        let assignment_id = Uuid::new_v4().to_string();
        let source_sha = hex::encode(Sha256::digest(&request.source));
        let max_output_bytes = request
            .limits
            .max_output_bytes
            .and_then(|value| usize::try_from(value).ok())
            .ok_or_else(|| RemoteFailure {
                message: "A valid output byte limit is required".into(),
                retryable: false,
            })?;
        let max_width = image_option_u32(&request.options, "output_width")?;
        let max_height = image_option_u32(&request.options, "output_height")?;
        let source = request.source;
        let assignment = JobAssignment {
            protocol_version: PROTOCOL_VERSION,
            assignment_id: assignment_id.clone(),
            job_id: job_id.to_string(),
            generation,
            capability: WorkerCapability::Image,
            input: StorageRef {
                storage_id: "core-http".to_string(),
                key: format!("/internal/workers/jobs/{assignment_id}/input"),
                version: Some(generation.to_string()),
                size_bytes: Some(source.len() as u64),
                sha256: Some(source_sha),
            },
            output: StorageRef {
                storage_id: "primary".to_string(),
                key: output_stage_key.to_string(),
                version: None,
                size_bytes: None,
                sha256: None,
            },
            declared_media_type: request.declared_media_type,
            limits: request.limits,
            options: request.options,
            queue_wait_us: request.queue_wait_us,
        };
        let (result_tx, result_rx) = oneshot::channel();
        state.pending.push_back(QueuedWork {
            assignment,
            source,
            max_output_bytes,
            max_width,
            max_height,
            result: result_tx,
        });
        drop(state);
        self.shared.notify.notify_one();

        match tokio::time::timeout(self.timeout, result_rx).await {
            Ok(Ok(Ok(output))) => Ok(Some(output)),
            Ok(Ok(Err(error))) => Err(error),
            Ok(Err(_)) => Err(RemoteFailure {
                message: "Worker dropped the assigned job".into(),
                retryable: true,
            }),
            Err(_) => {
                self.expire_assignment(&assignment_id).await;
                Err(RemoteFailure {
                    message: "Worker assignment timed out".into(),
                    retryable: true,
                })
            }
        }
    }

    async fn expire_assignment(&self, assignment_id: &str) {
        let mut state = self.shared.state.lock().await;
        state
            .pending
            .retain(|work| work.assignment.assignment_id != assignment_id);
        if let Some(work) = state.in_flight.remove(assignment_id)
            && let Some(worker) = state.workers.get_mut(&work.worker_id)
        {
            worker.in_flight = worker.in_flight.saturating_sub(1);
        }
        drop(state);
        self.shared.notify.notify_one();
    }
}

fn image_option_u32(options: &serde_json::Value, name: &str) -> Result<u32, RemoteFailure> {
    options
        .get(name)
        .and_then(serde_json::Value::as_u64)
        .and_then(|value| u32::try_from(value).ok())
        .filter(|value| *value > 0)
        .ok_or_else(|| RemoteFailure {
            message: format!("Invalid image processor option: {}", name),
            retryable: false,
        })
}

pub(crate) async fn register_worker(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(registration): Json<WorkerRegistration>,
) -> Result<StatusCode, ApiError> {
    if !state.worker_dispatcher.authorize(&headers) {
        return Err(ApiError::Unauthorized);
    }
    state.worker_dispatcher.register(registration).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn heartbeat_worker(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<WorkerPoll>,
) -> Result<StatusCode, ApiError> {
    if !state.worker_dispatcher.authorize(&headers) {
        return Err(ApiError::Unauthorized);
    }
    state
        .worker_dispatcher
        .heartbeat(&request.worker_id)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn poll_worker(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<WorkerPoll>,
) -> Result<Response, ApiError> {
    if !state.worker_dispatcher.authorize(&headers) {
        return Err(ApiError::Unauthorized);
    }
    match state
        .worker_dispatcher
        .next_assignment(&request.worker_id)
        .await?
    {
        Some(assignment) => Ok(Json(assignment).into_response()),
        None => Ok(StatusCode::NO_CONTENT.into_response()),
    }
}

pub(crate) async fn get_worker_input(
    State(state): State<AppState>,
    Path(assignment_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    if !state.worker_dispatcher.authorize(&headers) {
        return Err(ApiError::Unauthorized);
    }
    let worker_id = worker_id(&headers)?;
    let input = state
        .worker_dispatcher
        .input(&worker_id, &assignment_id)
        .await
        .ok_or_else(|| ApiError::NotFound("Worker assignment not found".to_string()))?;
    let mut response = input.into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        "application/octet-stream".parse().expect("static header"),
    );
    Ok(response)
}

pub(crate) async fn post_worker_result(
    State(state): State<AppState>,
    Path(assignment_id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<StatusCode, ApiError> {
    if !state.worker_dispatcher.authorize(&headers) {
        return Err(ApiError::Unauthorized);
    }
    let worker_id = worker_id(&headers)?;
    let metadata = headers
        .get("x-worker-result")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| serde_json::from_str::<WorkerResultMetadata>(value).ok())
        .ok_or_else(|| ApiError::BadRequest("Invalid worker result metadata".to_string()))?;
    if !body.is_empty() {
        return Err(ApiError::BadRequest(
            "Worker results must be staged directly in the configured storage".to_string(),
        ));
    }
    state
        .worker_dispatcher
        .complete(&worker_id, &assignment_id, metadata)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

fn worker_id(headers: &HeaderMap) -> Result<String, ApiError> {
    headers
        .get("x-worker-id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| ApiError::BadRequest("Missing X-Worker-ID".to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use processor_contract::{ProcessingLimits, Processor};

    fn request() -> ProcessingRequest {
        ProcessingRequest {
            source: Bytes::from_static(b"source-image"),
            declared_media_type: Some("image/png".to_string()),
            limits: ProcessingLimits {
                max_output_bytes: Some(1024),
            },
            options: serde_json::json!({
                "output_width": 64,
                "output_height": 64,
                "max_decode_dimension": 4096,
                "max_decode_allocation_bytes": 1024 * 1024,
            }),
            queue_wait_us: 0,
        }
    }

    fn registration(worker_id: &str) -> WorkerRegistration {
        WorkerRegistration {
            protocol_version: PROTOCOL_VERSION,
            worker_id: worker_id.to_string(),
            capabilities: vec![WorkerCapability::Image],
            max_in_flight: 1,
        }
    }

    fn metadata(assignment: &JobAssignment, bytes: &[u8]) -> WorkerResultMetadata {
        WorkerResultMetadata {
            protocol_version: PROTOCOL_VERSION,
            assignment_id: assignment.assignment_id.clone(),
            job_id: assignment.job_id.clone(),
            generation: assignment.generation,
            outcome: JobOutcome::Succeeded {
                output: StorageRef {
                    storage_id: assignment.output.storage_id.clone(),
                    key: assignment.output.key.clone(),
                    version: None,
                    size_bytes: Some(bytes.len() as u64),
                    sha256: Some(hex::encode(Sha256::digest(bytes))),
                },
            },
            media_type: Some("image/webp".to_string()),
            metadata: serde_json::json!({"format":"webp","width":1,"height":1}),
        }
    }

    fn valid_webp() -> Bytes {
        let mut source = std::io::Cursor::new(Vec::new());
        image::DynamicImage::new_rgb8(1, 1)
            .write_to(&mut source, image::ImageFormat::Png)
            .unwrap();
        processor_image::ImageProcessor
            .process(ProcessingRequest {
                source: Bytes::from(source.into_inner()),
                declared_media_type: Some("image/png".to_string()),
                limits: ProcessingLimits {
                    max_output_bytes: Some(1024),
                },
                options: serde_json::json!({
                    "output_width": 64,
                    "output_height": 64,
                    "max_decode_dimension": 4096,
                    "max_decode_allocation_bytes": 1024 * 1024,
                }),
                queue_wait_us: 0,
            })
            .unwrap()
            .bytes
    }

    #[tokio::test]
    async fn authenticated_worker_receives_and_completes_matching_assignment() {
        let dispatcher = WorkerDispatcher::new(true, Some("secret".into()), 5, 2);
        dispatcher.register(registration("image-1")).await.unwrap();
        let task_dispatcher = dispatcher.clone();
        let dispatch = tokio::spawn(async move {
            task_dispatcher
                .dispatch_image(
                    "job-1",
                    4,
                    "__image_worker_results/job-1/4/worker.webp",
                    request(),
                )
                .await
        });
        let assignment = dispatcher
            .next_assignment("image-1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            dispatcher.input("image-1", &assignment.assignment_id).await,
            Some(Bytes::from_static(b"source-image"))
        );

        let output = valid_webp();
        dispatcher
            .complete(
                "image-1",
                &assignment.assignment_id,
                metadata(&assignment, &output),
            )
            .await
            .unwrap();
        let processed = dispatch.await.unwrap().unwrap().unwrap();
        assert_eq!(processed.reference.size_bytes, Some(output.len() as u64));
        assert_eq!(processed.metadata["width"], 1);
        assert_eq!(processed.metadata["height"], 1);
    }

    #[tokio::test]
    async fn heartbeat_refreshes_worker_liveness_and_unknown_workers_are_rejected() {
        let dispatcher = WorkerDispatcher::new(true, Some("secret".into()), 5, 2);
        assert!(matches!(
            dispatcher.heartbeat("missing-worker").await,
            Err(ApiError::Unauthorized)
        ));
        dispatcher.register(registration("image-1")).await.unwrap();
        {
            let mut state = dispatcher.shared.state.lock().await;
            state.workers.get_mut("image-1").unwrap().last_seen =
                SystemTime::now() - Duration::from_secs(10);
        }
        dispatcher.heartbeat("image-1").await.unwrap();

        let task_dispatcher = dispatcher.clone();
        let dispatch = tokio::spawn(async move {
            task_dispatcher
                .dispatch_image(
                    "job-1",
                    4,
                    "__image_worker_results/job-1/4/worker.webp",
                    request(),
                )
                .await
        });
        let assignment = dispatcher
            .next_assignment("image-1")
            .await
            .unwrap()
            .unwrap();
        let output = valid_webp();
        dispatcher
            .complete(
                "image-1",
                &assignment.assignment_id,
                metadata(&assignment, &output),
            )
            .await
            .unwrap();
        assert!(dispatch.await.unwrap().unwrap().is_some());
    }

    #[tokio::test]
    async fn stale_generation_is_rejected_without_consuming_assignment() {
        let dispatcher = WorkerDispatcher::new(true, Some("secret".into()), 5, 2);
        dispatcher.register(registration("image-1")).await.unwrap();
        let task_dispatcher = dispatcher.clone();
        let dispatch = tokio::spawn(async move {
            task_dispatcher
                .dispatch_image(
                    "job-1",
                    8,
                    "__image_worker_results/job-1/8/worker.webp",
                    request(),
                )
                .await
        });
        let assignment = dispatcher
            .next_assignment("image-1")
            .await
            .unwrap()
            .unwrap();
        let output = valid_webp();
        let mut stale = metadata(&assignment, &output);
        stale.generation = 7;
        assert!(matches!(
            dispatcher
                .complete("image-1", &assignment.assignment_id, stale)
                .await,
            Err(ApiError::Conflict(_))
        ));
        dispatcher
            .complete(
                "image-1",
                &assignment.assignment_id,
                metadata(&assignment, &output),
            )
            .await
            .unwrap();
        assert!(dispatch.await.unwrap().unwrap().is_some());
    }

    #[tokio::test]
    async fn output_outside_policy_is_rejected_before_job_receives_it() {
        let dispatcher = WorkerDispatcher::new(true, Some("secret".into()), 5, 2);
        dispatcher.register(registration("image-1")).await.unwrap();
        let task_dispatcher = dispatcher.clone();
        let dispatch = tokio::spawn(async move {
            task_dispatcher
                .dispatch_image(
                    "job-1",
                    1,
                    "__image_worker_results/job-1/1/worker.webp",
                    request(),
                )
                .await
        });
        let assignment = dispatcher
            .next_assignment("image-1")
            .await
            .unwrap()
            .unwrap();
        let output = Bytes::from(vec![0_u8; 2048]);
        dispatcher
            .complete(
                "image-1",
                &assignment.assignment_id,
                metadata(&assignment, &output),
            )
            .await
            .unwrap();
        let result = dispatch.await.unwrap().unwrap_err();
        assert!(
            !result.retryable,
            "invalid worker output must be non-retryable"
        );
    }

    #[tokio::test]
    async fn no_registered_worker_uses_in_process_fallback_signal() {
        let dispatcher = WorkerDispatcher::new(true, Some("secret".into()), 5, 2);
        assert!(
            dispatcher
                .dispatch_image(
                    "job-1",
                    1,
                    "__image_worker_results/job-1/1/worker.webp",
                    request(),
                )
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn expired_assignment_returns_retryable_failure_to_durable_handler() {
        let dispatcher = WorkerDispatcher::new(true, Some("secret".into()), 5, 2);
        dispatcher.register(registration("image-1")).await.unwrap();
        let task_dispatcher = dispatcher.clone();
        let dispatch = tokio::spawn(async move {
            task_dispatcher
                .dispatch_image(
                    "job-1",
                    1,
                    "__image_worker_results/job-1/1/worker.webp",
                    request(),
                )
                .await
        });
        let assignment = dispatcher
            .next_assignment("image-1")
            .await
            .unwrap()
            .unwrap();
        dispatcher
            .expire_assignment(&assignment.assignment_id)
            .await;
        let failure = dispatch.await.unwrap().unwrap_err();
        assert!(failure.retryable);
    }

    #[tokio::test]
    async fn registration_rejects_protocol_mismatch_and_live_duplicate() {
        let dispatcher = WorkerDispatcher::new(true, Some("secret".into()), 5, 2);
        let mut incompatible = registration("image-1");
        incompatible.protocol_version += 1;
        assert!(matches!(
            dispatcher.register(incompatible).await,
            Err(ApiError::BadRequest(_))
        ));
        let mut excessive_capacity = registration("too-large");
        excessive_capacity.max_in_flight = 1025;
        assert!(matches!(
            dispatcher.register(excessive_capacity).await,
            Err(ApiError::BadRequest(_))
        ));
        dispatcher.register(registration("image-1")).await.unwrap();
        let task_dispatcher = dispatcher.clone();
        let dispatch = tokio::spawn(async move {
            task_dispatcher
                .dispatch_image(
                    "job-1",
                    1,
                    "__image_worker_results/job-1/1/worker.webp",
                    request(),
                )
                .await
        });
        let _assignment = dispatcher
            .next_assignment("image-1")
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            dispatcher.register(registration("image-1")).await,
            Err(ApiError::Conflict(_))
        ));
        dispatch.abort();
    }

    #[test]
    fn worker_endpoints_require_the_separate_bearer_token() {
        let dispatcher = WorkerDispatcher::new(true, Some("worker-secret".into()), 5, 2);
        let mut headers = HeaderMap::new();
        headers.insert(header::AUTHORIZATION, "Bearer wrong".parse().unwrap());
        assert!(!dispatcher.authorize(&headers));
        headers.insert(
            header::AUTHORIZATION,
            "Bearer worker-secret".parse().unwrap(),
        );
        assert!(dispatcher.authorize(&headers));
    }
}
