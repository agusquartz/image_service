use bytes::Bytes;
use opendal::Operator;
use processor_contract::{ProcessingError, ProcessingRequest, Processor};
use processor_image::ImageProcessor;
use reqwest::{Client, StatusCode, Url};
use sha2::{Digest, Sha256};
use std::{collections::HashMap, env, error::Error, path::PathBuf, sync::Arc, time::Duration};
use tokio::{sync::watch, task::JoinSet};
use worker_protocol::{
    JobAssignment, JobOutcome, PROTOCOL_VERSION, StorageRef, WorkerCapability, WorkerRegistration,
    WorkerResultMetadata,
};

#[derive(Clone)]
struct WorkerConfig {
    core_url: Url,
    core_socket: Option<PathBuf>,
    token: String,
    worker_id: String,
    max_in_flight: u32,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(filter)
        .with_target(false)
        .init();

    let config = WorkerConfig::from_env()?;
    let storage = Arc::new(build_storage_operator()?);
    let mut client_builder = Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(360));
    if let Some(path) = &config.core_socket {
        #[cfg(unix)]
        {
            client_builder = client_builder.unix_socket(path.as_path());
        }
        #[cfg(not(unix))]
        return Err("IMAGE_WORKER_CORE_SOCKET is only supported on Unix".into());
    }
    let client = client_builder.build()?;
    let processor: Arc<dyn Processor> = Arc::new(ImageProcessor);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut workers = JoinSet::new();
    let mut signal = tokio::spawn(shutdown_signal());

    tokio::select! {
        result = register_until_ready(&client, &config, shutdown_rx.clone()) => result?,
        signal_result = &mut signal => {
            signal_result??;
            let _ = shutdown_tx.send(true);
            return Ok(());
        }
    }
    tracing::info!(worker_id = %config.worker_id, core = %config.core_url, max_in_flight = config.max_in_flight, "image worker connected to Core");

    for _ in 0..config.max_in_flight {
        let client = client.clone();
        let config = config.clone();
        let processor = processor.clone();
        let storage = storage.clone();
        let shutdown = shutdown_rx.clone();
        workers.spawn(async move { poll_loop(client, config, processor, storage, shutdown).await });
    }

    tokio::select! {
        signal_result = &mut signal => signal_result??,
        result = workers.join_next() => {
            if let Some(Err(error)) = result {
                tracing::error!(%error, "worker polling task stopped unexpectedly");
            }
        }
    }

    let _ = shutdown_tx.send(true);
    tracing::info!("worker received shutdown signal; draining active assignments");
    while let Some(result) = workers.join_next().await {
        if let Err(error) = result {
            tracing::error!(%error, "worker task failed during shutdown");
        }
    }
    tracing::info!("worker shutdown complete");
    Ok(())
}

impl WorkerConfig {
    fn from_env() -> Result<Self, Box<dyn Error + Send + Sync>> {
        let core_socket = env::var("IMAGE_WORKER_CORE_SOCKET")
            .ok()
            .map(|path| path.trim().to_string())
            .filter(|path| !path.is_empty())
            .map(PathBuf::from);
        let raw_url = env::var("IMAGE_WORKER_CORE_URL")
            .ok()
            .filter(|url| !url.trim().is_empty());
        if core_socket.is_some() == raw_url.is_some() {
            return Err(
                "configure exactly one of IMAGE_WORKER_CORE_SOCKET or IMAGE_WORKER_CORE_URL".into(),
            );
        }
        let mut core_url = match raw_url {
            Some(raw_url) => Url::parse(&raw_url)?,
            None => Url::parse("http://localhost/")?,
        };
        if !matches!(core_url.scheme(), "http" | "https") {
            return Err("IMAGE_WORKER_CORE_URL must use http or https".into());
        }
        if !core_url.path().ends_with('/') {
            let path = format!("{}/", core_url.path());
            core_url.set_path(&path);
        }
        let token = env::var("IMAGE_WORKER_AUTH_TOKEN")?;
        if token.trim().is_empty() {
            return Err("IMAGE_WORKER_AUTH_TOKEN cannot be empty".into());
        }
        let worker_id = env::var("IMAGE_WORKER_ID")?;
        if worker_id.trim().is_empty() {
            return Err("IMAGE_WORKER_ID cannot be empty".into());
        }
        let max_in_flight = env::var("IMAGE_WORKER_MAX_IN_FLIGHT")
            .unwrap_or_else(|_| "1".to_string())
            .parse::<u32>()?;
        if max_in_flight == 0 || max_in_flight > 1024 {
            return Err("IMAGE_WORKER_MAX_IN_FLIGHT must be between 1 and 1024".into());
        }
        Ok(Self {
            core_url,
            core_socket,
            token,
            worker_id,
            max_in_flight,
        })
    }
}

async fn register_until_ready(
    client: &Client,
    config: &WorkerConfig,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let registration = WorkerRegistration {
        protocol_version: PROTOCOL_VERSION,
        worker_id: config.worker_id.clone(),
        capabilities: vec![WorkerCapability::Image],
        max_in_flight: config.max_in_flight,
    };
    loop {
        let response = client
            .post(config.core_url.join("internal/workers/register")?)
            .bearer_auth(&config.token)
            .json(&registration)
            .send()
            .await;
        match response {
            Ok(response) if response.status().is_success() => return Ok(()),
            Ok(response) => {
                tracing::warn!(status = %response.status(), "Core has not accepted worker registration; retrying")
            }
            Err(error) => tracing::warn!(%error, "cannot reach Core to register worker; retrying"),
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(5)) => {},
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Err("worker shutdown requested before registration".into());
                }
            }
        }
    }
}

async fn poll_loop(
    client: Client,
    config: WorkerConfig,
    processor: Arc<dyn Processor>,
    storage: Arc<Operator>,
    mut shutdown: watch::Receiver<bool>,
) {
    let poll_url = match config.core_url.join("internal/workers/next") {
        Ok(url) => url,
        Err(error) => {
            tracing::error!(%error, "invalid Core URL");
            return;
        }
    };
    loop {
        if *shutdown.borrow() {
            return;
        }
        let poll = client
            .post(poll_url.clone())
            .bearer_auth(&config.token)
            .json(&serde_json::json!({ "worker_id": config.worker_id }));
        let response = tokio::select! {
            _ = shutdown.changed() => return,
            response = poll.send() => response,
        };
        let response = match response {
            Ok(response) if response.status() == StatusCode::NO_CONTENT => continue,
            Ok(response) if response.status().is_success() => response,
            Ok(response) => {
                tracing::warn!(status = %response.status(), "Core rejected worker poll");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
            Err(error) => {
                tracing::warn!(%error, "worker could not poll Core");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        let assignment = match response.json::<JobAssignment>().await {
            Ok(assignment) => assignment,
            Err(error) => {
                tracing::error!(%error, "Core returned an invalid worker assignment");
                continue;
            }
        };
        process_assignment(
            &client,
            &config,
            processor.clone(),
            storage.clone(),
            assignment,
        )
        .await;
    }
}

async fn process_assignment(
    client: &Client,
    config: &WorkerConfig,
    processor: Arc<dyn Processor>,
    storage: Arc<Operator>,
    assignment: JobAssignment,
) {
    let assignment_id = assignment.assignment_id.clone();
    let result_url = match config
        .core_url
        .join(&format!("internal/workers/jobs/{assignment_id}/result"))
    {
        Ok(url) => url,
        Err(error) => {
            tracing::error!(%error, "invalid assignment result URL");
            return;
        }
    };
    let processed = process_remote_assignment(client, config, processor, &assignment).await;
    let metadata = match processed {
        Ok(output) => {
            let size_bytes = output.bytes.len() as u64;
            let sha = hex::encode(Sha256::digest(&output.bytes));
            match storage.write(&assignment.output.key, output.bytes).await {
                Ok(_) => WorkerResultMetadata {
                    protocol_version: PROTOCOL_VERSION,
                    assignment_id: assignment.assignment_id.clone(),
                    job_id: assignment.job_id.clone(),
                    generation: assignment.generation,
                    outcome: JobOutcome::Succeeded {
                        output: StorageRef {
                            storage_id: assignment.output.storage_id.clone(),
                            key: assignment.output.key.clone(),
                            version: None,
                            size_bytes: Some(size_bytes),
                            sha256: Some(sha),
                        },
                    },
                    media_type: Some(output.media_type.to_string()),
                    metadata: output.metadata,
                },
                Err(error) => {
                    tracing::warn!(%error, job_id = %assignment.job_id, "worker could not write the result to storage staging");
                    failed_result(&assignment, "result_staging_write_failed", true)
                }
            }
        }
        Err((error_code, retryable)) => failed_result(&assignment, &error_code, retryable),
    };

    let metadata = match serde_json::to_string(&metadata) {
        Ok(metadata) => metadata,
        Err(error) => {
            tracing::error!(%error, job_id = %assignment.job_id, "cannot serialize worker result");
            return;
        }
    };
    let response = client
        .post(result_url)
        .bearer_auth(&config.token)
        .header("x-worker-id", &config.worker_id)
        .header("x-worker-result", metadata)
        .body(Bytes::new())
        .send()
        .await;
    match response {
        Ok(response) if response.status().is_success() => {
            tracing::debug!(job_id = %assignment.job_id, generation = assignment.generation, "worker result accepted by Core");
        }
        Ok(response) => {
            tracing::warn!(job_id = %assignment.job_id, status = %response.status(), "Core rejected worker result; durable job will be retried")
        }
        Err(error) => {
            tracing::warn!(job_id = %assignment.job_id, %error, "worker result delivery failed; durable job will be retried")
        }
    }
}

fn failed_result(
    assignment: &JobAssignment,
    error_code: &str,
    retryable: bool,
) -> WorkerResultMetadata {
    WorkerResultMetadata {
        protocol_version: PROTOCOL_VERSION,
        assignment_id: assignment.assignment_id.clone(),
        job_id: assignment.job_id.clone(),
        generation: assignment.generation,
        outcome: JobOutcome::Failed {
            error_code: error_code.to_string(),
            retryable,
        },
        media_type: None,
        metadata: serde_json::Value::Null,
    }
}

fn build_storage_operator() -> Result<Operator, Box<dyn Error + Send + Sync>> {
    let scheme = env::var("IMAGE_STORAGE_SCHEME").unwrap_or_else(|_| "fs".to_string());
    let mut options = HashMap::new();
    for (key, value) in env::vars() {
        let Some(option) = key.strip_prefix("IMAGE_STORAGE_") else {
            continue;
        };
        if option == "SCHEME" || value.is_empty() {
            continue;
        }
        options.insert(option.to_ascii_lowercase(), value);
    }
    if scheme == "fs" && !options.contains_key("root") {
        let root = dirs::data_local_dir()
            .ok_or("could not determine the local data directory for shared filesystem storage")?
            .join("image-service")
            .join("images");
        options.insert("root".to_string(), root.to_string_lossy().into_owned());
    }
    if scheme == "fs"
        && !options.contains_key("atomic_write_dir")
        && let Some(root) = options.get("root")
    {
        options.insert(
            "atomic_write_dir".to_string(),
            PathBuf::from(root)
                .join(".tmp")
                .to_string_lossy()
                .into_owned(),
        );
    }
    Ok(Operator::via_iter(&scheme, options)?)
}

async fn process_remote_assignment(
    client: &Client,
    config: &WorkerConfig,
    processor: Arc<dyn Processor>,
    assignment: &JobAssignment,
) -> Result<processor_contract::ProcessingOutput, (String, bool)> {
    if assignment.protocol_version != PROTOCOL_VERSION
        || assignment.capability != WorkerCapability::Image
    {
        return Err(("unsupported_assignment".to_string(), false));
    }
    let source_url = config
        .core_url
        .join(&assignment.input.key)
        .map_err(|_| ("invalid_input_reference".to_string(), false))?;
    let source = client
        .get(source_url)
        .bearer_auth(&config.token)
        .header("x-worker-id", &config.worker_id)
        .send()
        .await
        .map_err(|_| ("core_input_unavailable".to_string(), true))?
        .error_for_status()
        .map_err(|_| ("core_input_unavailable".to_string(), true))?
        .bytes()
        .await
        .map_err(|_| ("core_input_unavailable".to_string(), true))?;
    if assignment
        .input
        .sha256
        .as_ref()
        .is_some_and(|expected| expected != &hex::encode(Sha256::digest(&source)))
    {
        return Err(("input_checksum_mismatch".to_string(), false));
    }
    let request = ProcessingRequest {
        source,
        declared_media_type: assignment.declared_media_type.clone(),
        limits: assignment.limits.clone(),
        options: assignment.options.clone(),
        queue_wait_us: assignment.queue_wait_us,
    };
    tokio::task::spawn_blocking(move || processor.process(request))
        .await
        .map_err(|_| ("processor_task_failed".to_string(), true))?
        .map_err(|error| match error {
            ProcessingError::UnsupportedMediaType(_) | ProcessingError::InvalidInput(_) => {
                ("invalid_image_input".to_string(), false)
            }
            ProcessingError::Failed(_) => ("image_processing_failed".to_string(), true),
        })
}

async fn shutdown_signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await
    }
}
