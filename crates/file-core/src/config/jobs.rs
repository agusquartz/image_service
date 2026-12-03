use super::{env, io, parse_bool_env, parse_bounded_u64, parse_bounded_usize};
use std::path::PathBuf;

pub(super) struct JobSettings {
    pub database_path: PathBuf,
    pub background_concurrency: usize,
    pub background_idle_seconds: u64,
    pub background_window_utc: Option<String>,
    pub retention_days: u64,
    pub async_image_max_jobs: usize,
    pub async_image_max_bytes: u64,
    pub storage_usage_enabled: bool,
    pub storage_catalog_path: PathBuf,
    pub storage_inventory_interval_seconds: u64,
    pub workers_enabled: bool,
    #[cfg(feature = "workers")]
    pub worker_auth_token: Option<String>,
    #[cfg(feature = "workers")]
    pub worker_socket_path: Option<PathBuf>,
    #[cfg(feature = "workers")]
    pub worker_assignment_timeout_seconds: u64,
    #[cfg(feature = "workers")]
    pub worker_pending_capacity: usize,
}

pub(super) fn load() -> io::Result<JobSettings> {
    let database_path = configured_path("IMAGE_JOB_DB_PATH", "jobs.sqlite3", None)?;
    let background_concurrency = parse_bounded_usize(
        "IMAGE_BACKGROUND_JOB_CONCURRENCY",
        1,
        1,
        tokio::sync::Semaphore::MAX_PERMITS,
    )?;
    let background_idle_seconds =
        parse_bounded_u64("IMAGE_BACKGROUND_IDLE_SECONDS", 30, 0, 86_400)?;
    let retention_days = parse_bounded_u64("IMAGE_JOB_RETENTION_DAYS", 30, 1, 3650)?;
    let async_image_max_jobs = parse_bounded_usize(
        "IMAGE_ASYNC_MAX_JOBS",
        1000,
        1,
        usize::try_from(i64::MAX).unwrap_or(usize::MAX),
    )?;
    let async_image_max_bytes =
        parse_bounded_u64("IMAGE_ASYNC_MAX_STAGED_BYTES", 1_073_741_824, 1, u64::MAX)?;
    let storage_usage_enabled = parse_bool_env("IMAGE_STORAGE_USAGE_ENABLED", false)?;
    let storage_catalog_path = configured_path(
        "IMAGE_STORAGE_CATALOG_DB_PATH",
        "storage-catalog.sqlite3",
        Some(&database_path),
    )?;
    let storage_inventory_interval_seconds = parse_bounded_u64(
        "IMAGE_STORAGE_INVENTORY_INTERVAL_SECONDS",
        3600,
        60,
        31 * 24 * 60 * 60,
    )?;
    let workers_enabled = parse_bool_env("IMAGE_WORKERS_ENABLED", false)?;
    let worker_auth_token = env::var("IMAGE_WORKER_AUTH_TOKEN")
        .ok()
        .map(|token| token.trim().to_string())
        .filter(|token| !token.is_empty());
    validate_worker_token(workers_enabled, worker_auth_token.as_deref())?;
    let worker_socket_path = env::var("IMAGE_WORKER_SOCKET_PATH")
        .ok()
        .map(|path| path.trim().to_string())
        .filter(|path| !path.is_empty())
        .map(PathBuf::from);
    if !workers_enabled && worker_socket_path.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "IMAGE_WORKER_SOCKET_PATH requires IMAGE_WORKERS_ENABLED=true",
        ));
    }
    let worker_assignment_timeout_seconds =
        parse_bounded_u64("IMAGE_WORKER_ASSIGNMENT_TIMEOUT_SECONDS", 300, 5, 86_400)?;
    let worker_pending_capacity =
        parse_bounded_usize("IMAGE_WORKER_PENDING_CAPACITY", 64, 1, 65_536)?;
    #[cfg(not(feature = "workers"))]
    let _ = (worker_assignment_timeout_seconds, worker_pending_capacity);
    let background_window_utc = env::var("IMAGE_BACKGROUND_WINDOW_UTC")
        .ok()
        .map(|window| window.trim().to_string())
        .filter(|window| !window.is_empty());
    if let Some(window) = &background_window_utc {
        job_scheduler::DailyUtcWindow::parse(window)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))?;
    }

    Ok(JobSettings {
        database_path,
        background_concurrency,
        background_idle_seconds,
        background_window_utc,
        retention_days,
        async_image_max_jobs,
        async_image_max_bytes,
        storage_usage_enabled,
        storage_catalog_path,
        storage_inventory_interval_seconds,
        workers_enabled,
        #[cfg(feature = "workers")]
        worker_auth_token,
        #[cfg(feature = "workers")]
        worker_socket_path,
        #[cfg(feature = "workers")]
        worker_assignment_timeout_seconds,
        #[cfg(feature = "workers")]
        worker_pending_capacity,
    })
}

fn validate_worker_token(workers_enabled: bool, worker_auth_token: Option<&str>) -> io::Result<()> {
    if workers_enabled && worker_auth_token.is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "IMAGE_WORKERS_ENABLED=true requires IMAGE_WORKER_AUTH_TOKEN",
        ));
    }
    Ok(())
}

fn configured_path(
    name: &str,
    default_file: &str,
    sibling_of: Option<&PathBuf>,
) -> io::Result<PathBuf> {
    match env::var(name) {
        Ok(path) if !path.trim().is_empty() => Ok(PathBuf::from(path)),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{name} cannot be empty"),
        )),
        Err(env::VarError::NotPresent) => {
            if let Some(sibling) = sibling_of {
                Ok(sibling.with_file_name(default_file))
            } else {
                Ok(dirs::data_local_dir()
                    .ok_or_else(|| {
                        io::Error::other("Could not determine the local data directory")
                    })?
                    .join("image-service")
                    .join(default_file))
            }
        }
        Err(error) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("Could not read {name}: {error}"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::validate_worker_token;

    #[test]
    fn worker_token_is_required_only_when_worker_dispatch_is_enabled() {
        assert!(validate_worker_token(false, None).is_ok());
        assert!(validate_worker_token(true, None).is_err());
        assert!(validate_worker_token(true, Some("separate-secret")).is_ok());
    }
}
