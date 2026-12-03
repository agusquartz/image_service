//! Persistent, eventually consistent storage usage catalog.

mod api;
mod catalog;
mod jobs;
pub(crate) use api::{
    get_policy_audit, get_policy_audit_findings, get_usage, get_view_counts,
    request_reconciliation, start_policy_audit,
};
pub(crate) use jobs::register_jobs;
mod views;
use views::{ensure_view_counts_schema, view_counter_worker};

use crate::{
    auth::require_auth,
    config::{ProcessingPolicy, ProcessingProfile, resolve_processing_policy},
    error::ApiError,
    images::{
        reduction::image_output_matches_policy,
        validation::{validate_namespace, validate_resource_id},
    },
    state::AppState,
};
use axum::{
    Json,
    extract::{Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use futures_util::StreamExt;
use job_scheduler::{
    ActivityTracker, IntervalSchedule, JobContext, JobFuture, JobHandler, JobOutcome, JobScheduler,
    NewJob,
};
use opendal::{EntryMode, Operator};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::Digest;
use std::{
    collections::HashMap,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{mpsc, oneshot};

const INVENTORY_JOB_KIND: &str = "storage.inventory.reconcile";
const INVENTORY_JOB_QUEUE: &str = "storage.inventory";
const INVENTORY_BATCH_SIZE: usize = 250;
const AUDIT_JOB_KIND: &str = "storage.policy.audit";
const AUDIT_JOB_QUEUE: &str = "storage.audit";
const AUDIT_BATCH_SIZE: usize = 10;
const CATALOG_JOB_KIND: &str = "storage.catalog.refresh";
const CATALOG_JOB_QUEUE: &str = "storage.catalog";
const VERIFY_JOB_KIND: &str = "storage.verify.object";
const VERIFY_JOB_QUEUE: &str = "storage.verify";
const MAINTENANCE_JOB_KIND: &str = "storage.maintenance.image";
const MAINTENANCE_JOB_QUEUE: &str = "storage.maintenance";
const VIEW_QUEUE_CAPACITY: usize = 4096;
const VIEW_FLUSH_BATCH_SIZE: usize = 256;
const VIEW_FLUSH_INTERVAL: Duration = Duration::from_millis(250);
pub(crate) const IMAGE_PROCESSOR_ID: &str = "image";

#[derive(Clone)]
pub(crate) struct StorageCatalog {
    connection: Arc<Mutex<Connection>>,
    view_events: mpsc::Sender<ViewEvent>,
    view_receiver: Arc<Mutex<Option<mpsc::Receiver<ViewEvent>>>>,
    dropped_view_events: Arc<AtomicU64>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum ViewKind {
    Full,
    Range,
    NotModified,
}

#[derive(Debug, Clone, Hash, PartialEq, Eq)]
struct ViewKey {
    processor: String,
    namespace: String,
    resource_id: String,
    slot: Option<u8>,
}

#[derive(Debug, Default, Clone, Copy)]
struct ViewDelta {
    full_gets: u64,
    range_gets: u64,
    not_modified_gets: u64,
}

enum ViewEvent {
    Read {
        key: ViewKey,
        kind: ViewKind,
    },
    Reset {
        processor: String,
        namespace: String,
        resource_id: String,
        slot: Option<u8>,
        reply: oneshot::Sender<Result<(), String>>,
    },
    Shutdown(oneshot::Sender<Result<(), String>>),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct InventoryObject {
    pub(crate) key: String,
    pub(crate) namespace: String,
    pub(crate) resource_id: String,
    pub(crate) slot: u8,
    pub(crate) size_bytes: u64,
    pub(crate) etag: Option<String>,
    pub(crate) modified_at: Option<String>,
}

pub(crate) async fn begin_http_mutation(
    state: &AppState,
    key: &crate::images::ImageKey,
    method: &'static str,
) -> Result<Option<String>, ApiError> {
    let Some(catalog) = &state.storage_catalog else {
        return Ok(None);
    };
    let id = uuid::Uuid::new_v4().to_string();
    catalog
        .journal_mutation(
            id.clone(),
            method,
            key.namespace.clone(),
            key.resource_id.clone(),
            Some(key.slot),
        )
        .await
        .map_err(ApiError::Internal)?;
    Ok(Some(id))
}

pub(crate) async fn begin_resource_delete(
    state: &AppState,
    namespace: &str,
    resource_id: &str,
) -> Result<Option<String>, ApiError> {
    let Some(catalog) = &state.storage_catalog else {
        return Ok(None);
    };
    let id = uuid::Uuid::new_v4().to_string();
    catalog
        .journal_mutation(
            id.clone(),
            "DELETE",
            namespace.to_owned(),
            resource_id.to_owned(),
            None,
        )
        .await
        .map_err(ApiError::Internal)?;
    Ok(Some(id))
}

pub(crate) async fn complete_http_mutation(
    state: &AppState,
    operation_id: Option<String>,
    namespace: &str,
    resource_id: &str,
    slot: Option<u8>,
    known_policy: Option<&ProcessingPolicy>,
    write_metadata: Option<&crate::images::StoredMetadata>,
) -> Result<(), ApiError> {
    let (Some(catalog), Some(operation_id)) = (&state.storage_catalog, operation_id) else {
        return Ok(());
    };
    let object = if let Some(slot) = slot {
        let key = crate::images::ImageKey::new(namespace.to_owned(), resource_id.to_owned(), slot)?;
        match state.store.stat(&key).await {
            Ok(metadata) => Some(InventoryObject {
                key: format!("{namespace}/{resource_id}/{slot:02}.webp"),
                namespace: namespace.to_owned(),
                resource_id: resource_id.to_owned(),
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
            Err(error) => {
                queue_mutation_recovery(
                    state,
                    Some(operation_id.clone()),
                    "MUTATION",
                    namespace,
                    resource_id,
                    Some(slot),
                )
                .await;
                return Err(error);
            }
        }
    } else {
        None
    };
    if let Err(error) = catalog
        .apply_mutation(
            operation_id.clone(),
            namespace.to_owned(),
            resource_id.to_owned(),
            slot,
            object.clone(),
        )
        .await
    {
        queue_mutation_recovery(
            state,
            Some(operation_id),
            "MUTATION",
            namespace,
            resource_id,
            slot,
        )
        .await;
        return Err(ApiError::Internal(error));
    }
    if object.is_none()
        && let Err(error) = catalog
            .reset_view_counts(namespace, resource_id, slot)
            .await
    {
        tracing::warn!(
            namespace,
            resource_id,
            slot,
            error = %error,
            "could not reset deleted image view counts"
        );
    }
    if let Some(object) = object {
        let write_is_current = write_metadata.is_some_and(|written| {
            object.size_bytes == written.content_length
                && object.etag == written.etag
                && object.modified_at
                    == written.last_modified.map(|value| {
                        value
                            .duration_since(UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_secs()
                            .to_string()
                    })
        });
        if let (Some(policy), true) = (known_policy, write_is_current) {
            let snapshot = policy_snapshot(state);
            let fingerprint = policy_fingerprint(&snapshot)?;
            catalog
                .record_verification(
                    object.clone(),
                    fingerprint,
                    "compliant".into(),
                    json!({
                        "format":"webp","animated":false,"width":policy.output_width,
                        "height":policy.output_height,"size_bytes":object.size_bytes,
                        "profile":policy.profile_name,"verified_by":"image_processor"
                    }),
                )
                .await
                .map_err(ApiError::Internal)?;
        } else if let Err(error) = enqueue_verification(state, catalog, object).await {
            tracing::error!(error=?error,"could not queue verification; periodic inventory will retry it");
        }
    }
    Ok(())
}

pub(crate) async fn queue_mutation_recovery(
    state: &AppState,
    operation_id: Option<String>,
    method: &str,
    namespace: &str,
    resource_id: &str,
    slot: Option<u8>,
) {
    let Some(operation_id) = operation_id else {
        return;
    };
    let mut job = NewJob::system(
        CATALOG_JOB_QUEUE,
        CATALOG_JOB_KIND,
        json!({"operation_id":operation_id,"method":method,"namespace":namespace,"resource_id":resource_id,"slot":slot}),
    );
    job.dedupe_key = Some(format!("storage-catalog-recovery:{operation_id}"));
    job.priority = 10;
    job.max_attempts = 10;
    if let Err(error) = state.job_scheduler.store().enqueue(job).await {
        tracing::error!(operation_id, error=%error, "could not enqueue storage journal recovery; pending journal entry will be retried after restart");
    }
}

async fn enqueue_verification(
    state: &AppState,
    catalog: &StorageCatalog,
    object: InventoryObject,
) -> Result<(), ApiError> {
    let snapshot = policy_snapshot(state);
    let fingerprint = policy_fingerprint(&snapshot)?;
    if catalog
        .verification_matches(&object, fingerprint.clone())
        .await
        .map_err(ApiError::Internal)?
    {
        return Ok(());
    }
    let mut job = NewJob::system(
        VERIFY_JOB_QUEUE,
        VERIFY_JOB_KIND,
        serde_json::to_value(&object).map_err(|error| ApiError::Internal(error.to_string()))?,
    );
    job.dedupe_key = Some(format!(
        "storage-verify:{}:{}:{}",
        object.key,
        object.etag.as_deref().unwrap_or("no-etag"),
        object.size_bytes
    ));
    job.policy_snapshot = json!({"policy":snapshot,"fingerprint":fingerprint});
    job.priority = -30;
    job.max_attempts = 5;
    state
        .job_scheduler
        .store()
        .enqueue(job)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?;
    Ok(())
}

fn policy_snapshot(state: &AppState) -> AuditPolicySnapshot {
    AuditPolicySnapshot {
        default_max_input_bytes: state.max_source_bytes,
        default_max_output_bytes: state.max_output_bytes,
        default_output_width: state.output_width,
        default_output_height: state.output_height,
        profiles: state.processing_profiles.clone(),
        namespace_profiles: state.namespace_profiles.clone(),
    }
}

fn policy_fingerprint(snapshot: &AuditPolicySnapshot) -> Result<String, ApiError> {
    let mut sorted_profiles = snapshot.profiles.iter().collect::<Vec<_>>();
    sorted_profiles.sort_by_key(|(name, _)| *name);
    let mut sorted_assignments = snapshot.namespace_profiles.iter().collect::<Vec<_>>();
    sorted_assignments.sort_by_key(|(namespace, _)| *namespace);
    let policy_json = serde_json::to_vec(&json!({
        "defaults": [snapshot.default_max_input_bytes, snapshot.default_max_output_bytes, snapshot.default_output_width, snapshot.default_output_height],
        "profiles": sorted_profiles,
        "namespace_profiles": sorted_assignments,
    })).map_err(|error| ApiError::Internal(error.to_string()))?;
    Ok(sha2::Sha256::digest(&policy_json)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

#[derive(Debug, Deserialize)]
pub(crate) struct UsageFilter {
    pub namespace: Option<String>,
    pub resource_id: Option<String>,
    pub slot: Option<u8>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct ViewFilter {
    pub processor: Option<String>,
    pub namespace: Option<String>,
    pub resource_id: Option<String>,
    pub slot: Option<u8>,
}

#[derive(Debug, Serialize)]
pub(crate) struct UsageResponse {
    scope: UsageScope,
    object_count: u64,
    total_bytes: u64,
    last_scan_started_at_ms: Option<i64>,
    last_scan_completed_at_ms: Option<i64>,
    scan_status: String,
    scan_age_seconds: Option<u64>,
    stale: bool,
}

#[derive(Debug, Serialize)]
struct ViewCountsResponse {
    scope: ViewScope,
    full_gets: u64,
    range_gets: u64,
    not_modified_gets: u64,
    total_get_requests: u64,
    last_updated_at_ms: Option<i64>,
    dropped_events_since_startup: u64,
    counts_are_approximate: bool,
    flush_interval_ms: u64,
}

#[derive(Debug, Serialize)]
struct ViewScope {
    processor: Option<String>,
    namespace: Option<String>,
    resource_id: Option<String>,
    slot: Option<u8>,
}

#[derive(Debug, Serialize)]
struct UsageScope {
    namespace: Option<String>,
    resource_id: Option<String>,
    slot: Option<u8>,
}

#[derive(Debug, Serialize)]
pub(crate) struct ReconcileResponse {
    job_id: String,
    status: &'static str,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AuditScope {
    pub namespace: Option<String>,
    pub resource_id: Option<String>,
    pub slot: Option<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AuditPolicySnapshot {
    default_max_input_bytes: usize,
    default_max_output_bytes: usize,
    default_output_width: u32,
    default_output_height: u32,
    profiles: HashMap<String, ProcessingProfile>,
    namespace_profiles: HashMap<String, String>,
}

impl AuditPolicySnapshot {
    fn policy_for(&self, namespace: &str) -> ProcessingPolicy {
        resolve_processing_policy(
            namespace,
            self.default_max_input_bytes,
            self.default_max_output_bytes,
            self.default_output_width,
            self.default_output_height,
            &self.profiles,
            &self.namespace_profiles,
        )
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct AuditCreatedResponse {
    audit_id: String,
    job_id: String,
    status: &'static str,
    inventory_scan_id: String,
    inventory_completed_at_ms: Option<i64>,
    inventory_stale: bool,
    policy_fingerprint: String,
}

#[derive(Debug, Serialize)]
struct AuditSummary {
    audit_id: String,
    job_id: Option<String>,
    status: String,
    scope: AuditScope,
    inventory_scan_id: String,
    inventory_completed_at_ms: Option<i64>,
    inventory_stale: bool,
    policy_fingerprint: String,
    inspected: u64,
    compliant: u64,
    violations: u64,
    changed: u64,
    errors: u64,
    created_at_ms: i64,
    updated_at_ms: i64,
}

#[derive(Debug, Serialize)]
struct AuditFinding {
    object_key: String,
    code: String,
    observed: Value,
}

#[derive(Debug, Serialize)]
struct AuditFindingsPage {
    audit_id: String,
    findings: Vec<AuditFinding>,
    next_cursor: Option<String>,
}

enum AuditObjectResult {
    Compliant(Value),
    Finding(String, Value),
    Uninspectable(String, Value),
    Changed(Value),
}

fn encode_findings_cursor(object_key: &str, code: &str) -> String {
    format!("{object_key}\n{code}")
        .bytes()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn decode_findings_cursor(cursor: &str) -> Result<(String, String), ApiError> {
    if cursor.is_empty() {
        return Err(ApiError::BadRequest("Invalid findings cursor".into()));
    }
    let bytes = cursor
        .as_bytes()
        .chunks(2)
        .map(|pair| {
            let [high, low] = pair else {
                return Err(ApiError::BadRequest("Invalid findings cursor".into()));
            };
            let pair = [*high, *low];
            let pair = std::str::from_utf8(&pair)
                .map_err(|_| ApiError::BadRequest("Invalid findings cursor".into()))?;
            u8::from_str_radix(pair, 16)
                .map_err(|_| ApiError::BadRequest("Invalid findings cursor".into()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let decoded = String::from_utf8(bytes)
        .map_err(|_| ApiError::BadRequest("Invalid findings cursor".into()))?;
    let (key, code) = decoded
        .split_once('\n')
        .ok_or_else(|| ApiError::BadRequest("Invalid findings cursor".into()))?;
    Ok((key.to_string(), code.to_string()))
}

async fn run_db<T>(
    connection: Arc<Mutex<Connection>>,
    task: impl FnOnce(&mut Connection) -> Result<T, rusqlite::Error> + Send + 'static,
) -> Result<T, String>
where
    T: Send + 'static,
{
    tokio::task::spawn_blocking(move || {
        let mut connection = connection
            .lock()
            .map_err(|_| "catalog lock poisoned".to_string())?;
        task(&mut connection).map_err(|error| error.to_string())
    })
    .await
    .map_err(|error| format!("catalog database task failed: {error}"))?
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

#[cfg(test)]
mod tests;
