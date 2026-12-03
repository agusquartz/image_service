//! HTTP-facing usage, view-count, reconciliation, and audit operations.

use super::*;

pub(crate) async fn get_usage(
    State(state): State<AppState>,
    Query(filter): Query<UsageFilter>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    require_usage_auth(&headers, &state)?;
    validate_usage_filter(&filter)?;
    let catalog = state
        .storage_catalog
        .as_ref()
        .ok_or_else(|| ApiError::NotFound("Storage usage reporting is disabled".to_string()))?;
    let usage = catalog
        .usage(filter, state.storage_inventory_interval_seconds)
        .await
        .map_err(ApiError::Internal)?;
    let mut response = Json(usage).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    Ok(response)
}

pub(crate) async fn get_view_counts(
    State(state): State<AppState>,
    Query(filter): Query<ViewFilter>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    require_usage_auth(&headers, &state)?;
    validate_usage_filter(&UsageFilter {
        namespace: filter.namespace.clone(),
        resource_id: filter.resource_id.clone(),
        slot: filter.slot,
    })?;
    if let Some(processor) = &filter.processor {
        validate_processor_id(processor)?;
    }
    let catalog = state
        .storage_catalog
        .as_ref()
        .ok_or_else(|| ApiError::NotFound("Storage usage reporting is disabled".to_string()))?;
    let counts = catalog
        .view_counts(filter, catalog.dropped_view_events.load(Ordering::Relaxed))
        .await
        .map_err(ApiError::Internal)?;
    let mut response = Json(counts).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    Ok(response)
}

pub(super) fn validate_processor_id(processor: &str) -> Result<(), ApiError> {
    if processor.is_empty()
        || processor.len() > 64
        || !processor
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        return Err(ApiError::BadRequest(
            "processor must be a lowercase identifier containing only letters, digits, or hyphens (up to 64 characters)".to_string(),
        ));
    }
    Ok(())
}

fn validate_usage_filter(filter: &UsageFilter) -> Result<(), ApiError> {
    if let Some(namespace) = &filter.namespace {
        validate_namespace(namespace)?;
    }
    if let Some(resource_id) = &filter.resource_id {
        if filter.namespace.is_none() {
            return Err(ApiError::BadRequest(
                "namespace is required when resource_id is provided".to_string(),
            ));
        }
        validate_resource_id(resource_id)?;
    }
    if filter.slot.is_some() && filter.resource_id.is_none() {
        return Err(ApiError::BadRequest(
            "resource_id is required when slot is provided".to_string(),
        ));
    }
    if let Some(slot) = filter.slot {
        crate::images::validation::validate_slot(slot)?;
    }
    Ok(())
}

pub(crate) async fn request_reconciliation(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    require_usage_auth(&headers, &state)?;
    let store = state.job_scheduler.store();
    let mut job = NewJob::system(INVENTORY_JOB_QUEUE, INVENTORY_JOB_KIND, Value::Null);
    job.dedupe_key = Some("storage-inventory:manual".to_string());
    job.priority = 20;
    let job_id = store
        .enqueue(job)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?;
    let mut response = (
        StatusCode::ACCEPTED,
        Json(ReconcileResponse {
            job_id,
            status: "queued",
        }),
    )
        .into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    Ok(response)
}

pub(crate) async fn start_policy_audit(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(scope): Json<AuditScope>,
) -> Result<Response, ApiError> {
    require_usage_auth(&headers, &state)?;
    validate_audit_scope(&scope)?;
    let catalog = state
        .storage_catalog
        .as_ref()
        .ok_or_else(|| ApiError::NotFound("Storage usage reporting is disabled".into()))?;
    let snapshot = AuditPolicySnapshot {
        default_max_input_bytes: state.max_source_bytes,
        default_max_output_bytes: state.max_output_bytes,
        default_output_width: state.output_width,
        default_output_height: state.output_height,
        profiles: state.processing_profiles.clone(),
        namespace_profiles: state.namespace_profiles.clone(),
    };
    let mut sorted_profiles = snapshot.profiles.iter().collect::<Vec<_>>();
    sorted_profiles.sort_by_key(|(name, _)| *name);
    let mut sorted_assignments = snapshot.namespace_profiles.iter().collect::<Vec<_>>();
    sorted_assignments.sort_by_key(|(namespace, _)| *namespace);
    let policy_json = serde_json::to_vec(&json!({
        "defaults": [snapshot.default_max_input_bytes, snapshot.default_max_output_bytes, snapshot.default_output_width, snapshot.default_output_height],
        "profiles": sorted_profiles,
        "namespace_profiles": sorted_assignments,
    })).map_err(|error| ApiError::Internal(error.to_string()))?;
    let fingerprint = sha2::Sha256::digest(&policy_json)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let audit_id = uuid::Uuid::new_v4().to_string();
    let (scan_id, completed_at) = catalog
        .create_audit(audit_id.clone(), scope, snapshot, fingerprint.clone())
        .await
        .map_err(|error| {
            if error.contains("Query returned no rows") {
                ApiError::Conflict("Run a storage reconciliation before starting an audit".into())
            } else {
                ApiError::Internal(error)
            }
        })?;
    let mut job = NewJob::system(
        AUDIT_JOB_QUEUE,
        AUDIT_JOB_KIND,
        json!({"audit_id": audit_id}),
    );
    job.dedupe_key = Some(format!("storage-policy-audit:{audit_id}"));
    job.policy_snapshot = json!({"inventory_scan_id":scan_id,"policy_fingerprint":fingerprint});
    job.priority = -20;
    job.max_attempts = 5;
    let job_id = match state.job_scheduler.store().enqueue(job).await {
        Ok(id) => id,
        Err(error) => {
            let _ = catalog.set_audit_status(audit_id, "failed").await;
            return Err(ApiError::Internal(error.to_string()));
        }
    };
    catalog
        .attach_audit_job(audit_id.clone(), job_id.clone())
        .await
        .map_err(ApiError::Internal)?;
    let stale = completed_at.is_none_or(|at| {
        now_ms().saturating_sub(at).max(0) as u64
            > state
                .storage_inventory_interval_seconds
                .saturating_mul(2)
                .saturating_mul(1000)
    });
    let mut response = (
        StatusCode::ACCEPTED,
        Json(AuditCreatedResponse {
            audit_id,
            job_id,
            status: "queued",
            inventory_scan_id: scan_id,
            inventory_completed_at_ms: completed_at,
            inventory_stale: stale,
            policy_fingerprint: fingerprint,
        }),
    )
        .into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    Ok(response)
}

pub(crate) async fn get_policy_audit(
    State(state): State<AppState>,
    axum::extract::Path(audit_id): axum::extract::Path<String>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    require_usage_auth(&headers, &state)?;
    let catalog = state
        .storage_catalog
        .as_ref()
        .ok_or_else(|| ApiError::NotFound("Storage usage reporting is disabled".into()))?;
    let summary = catalog
        .audit_summary(
            audit_id,
            state.storage_inventory_interval_seconds.saturating_mul(2),
        )
        .await
        .map_err(|error| {
            if error.contains("Query returned no rows") {
                ApiError::NotFound("Storage audit not found".into())
            } else {
                ApiError::Internal(error)
            }
        })?;
    let mut response = Json(summary).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    Ok(response)
}

#[derive(Debug, Deserialize)]
pub(crate) struct FindingsQuery {
    after: Option<String>,
    limit: Option<usize>,
}

pub(crate) async fn get_policy_audit_findings(
    State(state): State<AppState>,
    axum::extract::Path(audit_id): axum::extract::Path<String>,
    Query(query): Query<FindingsQuery>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    require_usage_auth(&headers, &state)?;
    let catalog = state
        .storage_catalog
        .as_ref()
        .ok_or_else(|| ApiError::NotFound("Storage usage reporting is disabled".into()))?;
    let cursor = query
        .after
        .map(|value| decode_findings_cursor(&value))
        .transpose()?;
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let page = catalog
        .audit_findings(audit_id, cursor, limit)
        .await
        .map_err(|error| {
            if error.contains("Query returned no rows") {
                ApiError::NotFound("Storage audit not found".into())
            } else {
                ApiError::Internal(error)
            }
        })?;
    let mut response = Json(page).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    Ok(response)
}

fn validate_audit_scope(scope: &AuditScope) -> Result<(), ApiError> {
    if let Some(namespace) = &scope.namespace {
        validate_namespace(namespace)?;
    }
    if let Some(resource) = &scope.resource_id {
        if scope.namespace.is_none() {
            return Err(ApiError::BadRequest(
                "namespace is required with resource_id".into(),
            ));
        }
        validate_resource_id(resource)?;
    }
    if let Some(slot) = scope.slot {
        if scope.resource_id.is_none() {
            return Err(ApiError::BadRequest(
                "resource_id is required with slot".into(),
            ));
        }
        crate::images::validation::validate_slot(slot)?;
    }
    Ok(())
}

fn require_usage_auth(headers: &HeaderMap, state: &AppState) -> Result<(), ApiError> {
    require_auth(
        headers,
        crate::config::AuthRequirement::Required,
        state.api_key.as_deref(),
    )
}
