// The Core-only variants intentionally compile image API configuration and
// error mappings for the workspace's default service build without using them.
#![cfg_attr(not(feature = "image-api"), allow(dead_code))]

#[cfg(all(
    feature = "image-api",
    not(any(feature = "image-inprocess", feature = "workers"))
))]
compile_error!("the image API requires the `image-inprocess` or `workers` feature");

mod auth;
mod config;
mod error;
mod health;
#[cfg(feature = "image-api")]
mod image_jobs;
#[cfg(feature = "image-api")]
pub(crate) mod images;
mod observability;
mod rate_limit;
#[cfg(feature = "image-api")]
mod resumable_uploads;
mod router;
mod server;
mod state;
#[cfg(feature = "image-api")]
mod storage_usage;
#[cfg(feature = "workers")]
mod worker_dispatch;

use std::{error::Error, time::Duration};
use tokio::net::TcpListener;

pub fn run() -> Result<(), Box<dyn Error + Send + Sync>> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(filter)
        .with_target(false)
        .init();

    let config = config::AppConfig::from_env()?;
    #[cfg(all(feature = "workers", not(feature = "image-inprocess")))]
    if !config.workers_enabled {
        return Err(
            "this Core build has no in-process image processor; set IMAGE_WORKERS_ENABLED=true to use image-worker".into(),
        );
    }
    let state = state::AppState::from_config(&config)?;
    let lifecycle = state.lifecycle.clone();
    let job_scheduler = state.job_scheduler.clone();
    let activity = state.activity.clone();
    let ready_flag = lifecycle.ready_flag();
    let bind_address = config.bind_address.clone();
    let shutdown_timeout = Duration::from_secs(config.shutdown_timeout_seconds);
    #[cfg(all(unix, feature = "workers"))]
    let worker_socket_path = config.worker_socket_path.clone();
    #[cfg(feature = "image-api")]
    let storage_catalog = state.storage_catalog.clone();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    #[cfg(feature = "image-api")]
    runtime
        .block_on(image_jobs::register_jobs(&state))
        .map_err(std::io::Error::other)?;
    #[cfg(feature = "image-api")]
    runtime
        .block_on(resumable_uploads::recover_staging(&state))
        .map_err(|error| std::io::Error::other(format!("{error:?}")))?;
    #[cfg(feature = "image-api")]
    if state.storage_catalog.is_some() {
        runtime
            .block_on(storage_usage::register_jobs(&state))
            .map_err(std::io::Error::other)?;
    }
    #[cfg(feature = "workers")]
    let worker_socket_app = if config.workers_enabled && config.worker_socket_path.is_some() {
        Some(router::build_worker_socket_router(state.clone()))
    } else {
        None
    };
    let app = router::build_router(state.clone());
    let result = runtime.block_on(async move {
        let listener = TcpListener::bind(&bind_address).await?;
        #[cfg(all(unix, feature = "workers"))]
        let worker_listener = worker_socket_path
            .as_deref()
            .map(server::bind_worker_socket)
            .transpose()?;
        #[cfg(all(unix, feature = "workers"))]
        let worker_socket = worker_listener.map(|listener| server::WorkerSocketServer {
            listener,
            app: worker_socket_app.expect("worker socket router created with configured path"),
        });
        #[cfg(all(unix, not(feature = "workers")))]
        let worker_socket = None;
        let job_runtime = job_scheduler.start(activity, ready_flag);
        lifecycle.set_ready(true);
        tracing::info!(address = %bind_address, "file infrastructure listening");
        tracing::info!(backend = %config.storage.scheme, "image storage configured");
        #[cfg(all(unix, feature = "workers"))]
        if worker_socket.is_some() {
            tracing::info!(path = %worker_socket_path.as_deref().expect("listener path configured").display(), "worker Unix socket listening");
        }
        let result = server::serve(
            listener,
            #[cfg(unix)]
            worker_socket,
            app,
            lifecycle,
            shutdown_timeout,
        )
        .await;
        #[cfg(all(unix, feature = "workers"))]
        if let Some(path) = worker_socket_path
            && let Err(error) = std::fs::remove_file(&path)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(path = %path.display(), %error, "could not remove worker Unix socket");
        }
        #[cfg(feature = "image-api")]
        if let Some(catalog) = storage_catalog
            && let Err(error) = catalog.shutdown_view_counter().await
        {
            tracing::error!(error=%error, "could not flush image view counts during shutdown");
        }
        job_runtime.shutdown(shutdown_timeout).await;
        result
    });
    runtime.shutdown_timeout(Duration::ZERO);
    if let Err(error) = &result {
        tracing::error!(error = %error, "file infrastructure stopped with an error");
    }
    result?;
    Ok(())
}

pub use job_scheduler as jobs;

#[cfg(feature = "worker-protocol")]
pub use worker_protocol as protocol;
