use bytes::Bytes;
use opendal::Operator;
use processor_contract::{ProcessingError, ProcessingRequest, Processor};
use processor_image::ImageProcessor;
use reqwest::{Client, StatusCode, Url, tls};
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
    heartbeat_interval_seconds: u64,
    ca_certificate: Option<Vec<u8>>,
    client_identity: Option<Vec<u8>>,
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
    if let Some(certificate) = &config.ca_certificate {
        client_builder =
            client_builder.add_root_certificate(tls::Certificate::from_pem(certificate)?);
    }
    if let Some(identity) = &config.client_identity {
        client_builder = client_builder.identity(tls::Identity::from_pem(identity)?);
    }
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
    let heartbeat_client = client.clone();
    let heartbeat_config = config.clone();
    workers.spawn(async move {
        heartbeat_loop(heartbeat_client, heartbeat_config, shutdown_rx).await;
    });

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
        validate_core_url(&core_url)?;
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
        let heartbeat_interval_seconds = env::var("IMAGE_WORKER_HEARTBEAT_INTERVAL_SECONDS")
            .unwrap_or_else(|_| "10".to_string())
            .parse::<u64>()?;
        if !(1..=60).contains(&heartbeat_interval_seconds) {
            return Err("IMAGE_WORKER_HEARTBEAT_INTERVAL_SECONDS must be between 1 and 60".into());
        }
        let ca_certificate_path = optional_path("IMAGE_WORKER_TLS_CA_CERT_PATH");
        let client_certificate_path = optional_path("IMAGE_WORKER_TLS_CLIENT_CERT_PATH");
        let client_key_path = optional_path("IMAGE_WORKER_TLS_CLIENT_KEY_PATH");
        if client_certificate_path.is_some() != client_key_path.is_some() {
            return Err("configure both IMAGE_WORKER_TLS_CLIENT_CERT_PATH and IMAGE_WORKER_TLS_CLIENT_KEY_PATH".into());
        }
        if (ca_certificate_path.is_some()
            || client_certificate_path.is_some()
            || client_key_path.is_some())
            && core_url.scheme() != "https"
        {
            return Err(
                "worker TLS certificate settings require an https IMAGE_WORKER_CORE_URL".into(),
            );
        }
        let ca_certificate = ca_certificate_path.map(std::fs::read).transpose()?;
        let client_identity = match (client_certificate_path, client_key_path) {
            (Some(certificate), Some(key)) => {
                let mut identity = std::fs::read(certificate)?;
                identity.extend_from_slice(b"\n");
                identity.extend_from_slice(&std::fs::read(key)?);
                Some(identity)
            }
            _ => None,
        };
        Ok(Self {
            core_url,
            core_socket,
            token,
            worker_id,
            max_in_flight,
            heartbeat_interval_seconds,
            ca_certificate,
            client_identity,
        })
    }
}

fn optional_path(name: &str) -> Option<PathBuf> {
    env::var(name)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

fn validate_core_url(url: &Url) -> Result<(), Box<dyn Error + Send + Sync>> {
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(
            "IMAGE_WORKER_CORE_URL must not contain credentials, a query, or a fragment".into(),
        );
    }
    if url.scheme() == "https" {
        return Ok(());
    }
    let loopback = url.host_str().is_some_and(|host| {
        let host = host.trim_start_matches('[').trim_end_matches(']');
        host == "localhost"
            || host.ends_with(".localhost")
            || host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|address| address.is_loopback())
    });
    if loopback {
        Ok(())
    } else {
        Err("remote IMAGE_WORKER_CORE_URL must use https; plain http is allowed only for loopback development".into())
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
    let mut failures = 0_u32;
    loop {
        let response = client
            .post(config.core_url.join("internal/workers/register")?)
            .bearer_auth(&config.token)
            .json(&registration)
            .send()
            .await;
        match response {
            Ok(response) if response.status().is_success() => {
                tracing::info!(worker_id = %config.worker_id, "worker registered with Core");
                return Ok(());
            }
            Ok(response) => {
                tracing::warn!(status = %response.status(), "Core has not accepted worker registration; retrying")
            }
            Err(error) => tracing::warn!(%error, "cannot reach Core to register worker; retrying"),
        }
        let delay = retry_delay(failures, &config.worker_id);
        failures = failures.saturating_add(1);
        tokio::select! {
            _ = tokio::time::sleep(delay) => {},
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
    let mut failures = 0_u32;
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
            Ok(response) if response.status() == StatusCode::NO_CONTENT => {
                failures = 0;
                continue;
            }
            Ok(response) if response.status() == StatusCode::UNAUTHORIZED => {
                tracing::warn!(worker_id = %config.worker_id, "Core no longer recognizes the worker; registering again");
                if register_until_ready(&client, &config, shutdown.clone())
                    .await
                    .is_err()
                {
                    return;
                }
                failures = 0;
                continue;
            }
            Ok(response) if response.status().is_success() => {
                failures = 0;
                response
            }
            Ok(response) => {
                tracing::warn!(status = %response.status(), "Core rejected worker poll");
                tokio::select! {
                    _ = tokio::time::sleep(retry_delay(failures, &config.worker_id)) => {},
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() { return; }
                    }
                }
                failures = failures.saturating_add(1);
                continue;
            }
            Err(error) => {
                tracing::warn!(%error, "worker could not poll Core");
                tokio::select! {
                    _ = tokio::time::sleep(retry_delay(failures, &config.worker_id)) => {},
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() { return; }
                    }
                }
                failures = failures.saturating_add(1);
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
        failures = 0;
    }
}

async fn heartbeat_loop(client: Client, config: WorkerConfig, mut shutdown: watch::Receiver<bool>) {
    let heartbeat_url = match config.core_url.join("internal/workers/heartbeat") {
        Ok(url) => url,
        Err(error) => {
            tracing::error!(%error, "invalid worker heartbeat URL");
            return;
        }
    };
    let mut interval =
        tokio::time::interval(Duration::from_secs(config.heartbeat_interval_seconds));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval.tick().await;
    let mut failures = 0_u32;
    loop {
        tokio::select! {
            _ = interval.tick() => {},
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() { return; }
            }
        }
        let response = client
            .post(heartbeat_url.clone())
            .bearer_auth(&config.token)
            .json(&serde_json::json!({ "worker_id": config.worker_id }))
            .send()
            .await;
        match response {
            Ok(response) if response.status().is_success() => failures = 0,
            Ok(response) if response.status() == StatusCode::UNAUTHORIZED => {
                tracing::warn!(worker_id = %config.worker_id, "Core no longer recognizes the worker during heartbeat; registering again");
                if register_until_ready(&client, &config, shutdown.clone())
                    .await
                    .is_err()
                {
                    return;
                }
                failures = 0;
            }
            Ok(response) => {
                tracing::warn!(status = %response.status(), "Core rejected worker heartbeat");
                failures = failures.saturating_add(1);
            }
            Err(error) => {
                tracing::warn!(%error, "worker heartbeat could not reach Core");
                failures = failures.saturating_add(1);
            }
        }
        if failures > 0 {
            tokio::select! {
                _ = tokio::time::sleep(retry_delay(failures, &config.worker_id)) => {},
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() { return; }
                }
            }
        }
    }
}

fn retry_delay(failures: u32, worker_id: &str) -> Duration {
    let exponent = failures.min(5);
    let base_seconds = 1_u64 << exponent;
    let jitter_bound = (base_seconds / 4).max(1);
    let jitter = worker_id.bytes().fold(failures as u64, |value, byte| {
        value.wrapping_mul(31).wrapping_add(byte as u64)
    }) % jitter_bound;
    Duration::from_secs((base_seconds + jitter).min(30))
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

#[cfg(test)]
mod tests {
    use super::{retry_delay, validate_core_url};
    use reqwest::Url;
    use std::time::Duration;

    #[test]
    fn remote_worker_url_requires_https_but_loopback_http_is_allowed() {
        for raw in [
            "http://localhost:3000",
            "http://127.0.0.1:3000",
            "http://[::1]:3000",
        ] {
            validate_core_url(&Url::parse(raw).unwrap()).unwrap();
        }
        validate_core_url(&Url::parse("https://core.internal:443").unwrap()).unwrap();
        assert!(validate_core_url(&Url::parse("http://core.internal:3000").unwrap()).is_err());
        assert!(validate_core_url(&Url::parse("http://192.0.2.10:3000").unwrap()).is_err());
    }

    #[test]
    fn core_url_rejects_embedded_credentials_and_query_parameters() {
        assert!(
            validate_core_url(&Url::parse("https://user:secret@core.internal").unwrap()).is_err()
        );
        assert!(
            validate_core_url(&Url::parse("https://core.internal/?token=secret").unwrap()).is_err()
        );
    }

    #[test]
    fn retry_backoff_is_capped_and_varies_by_worker_identity() {
        let capped = retry_delay(100, "worker-a");
        assert!(capped <= Duration::from_secs(30));
        assert!(retry_delay(0, "worker-a") >= Duration::from_secs(1));
        let first = retry_delay(4, "worker-a");
        let second = retry_delay(4, "worker-b");
        assert!(first >= Duration::from_secs(16));
        assert!(first < Duration::from_secs(20));
        assert!(second >= Duration::from_secs(16));
        assert!(second < Duration::from_secs(20));
    }
}
