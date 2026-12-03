use super::*;
use job_scheduler::{ActivityTracker, JobStatus, SchedulerConfig};
use std::collections::HashMap;

fn test_catalog() -> (tempfile::TempDir, StorageCatalog) {
    let directory = tempfile::tempdir().expect("temporary catalog directory");
    let catalog = StorageCatalog::open(directory.path().join("catalog.sqlite3"))
        .expect("catalog should open");
    (directory, catalog)
}

fn inventory_object(
    key: &str,
    namespace: &str,
    resource_id: &str,
    slot: u8,
    bytes: u64,
) -> InventoryObject {
    InventoryObject {
        key: key.to_string(),
        namespace: namespace.to_string(),
        resource_id: resource_id.to_string(),
        slot,
        size_bytes: bytes,
        etag: None,
        modified_at: None,
    }
}

#[tokio::test]
async fn view_counts_batch_full_range_and_conditional_gets_and_delete_resets_scope() {
    let (_directory, catalog) = test_catalog();
    catalog.start_view_counter_worker().unwrap();

    catalog.record_view("products", "845", 1, ViewKind::Full);
    catalog.record_view("products", "845", 1, ViewKind::Full);
    catalog.record_view("products", "845", 1, ViewKind::Range);
    catalog.record_view("products", "845", 1, ViewKind::NotModified);
    catalog.record_view("products", "845", 2, ViewKind::Full);

    catalog
        .reset_view_counts("products", "845", Some(1))
        .await
        .unwrap();
    catalog.record_view("products", "845", 1, ViewKind::Full);
    catalog.shutdown_view_counter().await.unwrap();

    let slot_one = catalog
        .view_counts(
            ViewFilter {
                processor: Some(IMAGE_PROCESSOR_ID.to_owned()),
                namespace: Some("products".into()),
                resource_id: Some("845".into()),
                slot: Some(1),
            },
            0,
        )
        .await
        .unwrap();
    assert_eq!(slot_one.full_gets, 1);
    assert_eq!(slot_one.range_gets, 0);
    assert_eq!(slot_one.not_modified_gets, 0);
    assert_eq!(slot_one.total_get_requests, 1);

    let resource = catalog
        .view_counts(
            ViewFilter {
                processor: Some(IMAGE_PROCESSOR_ID.to_owned()),
                namespace: Some("products".into()),
                resource_id: Some("845".into()),
                slot: None,
            },
            0,
        )
        .await
        .unwrap();
    assert_eq!(resource.full_gets, 2);
    assert_eq!(resource.total_get_requests, 2);
}

#[tokio::test]
async fn concurrent_view_events_are_coalesced_without_losing_counts() {
    let (_directory, catalog) = test_catalog();
    catalog.start_view_counter_worker().unwrap();
    let mut tasks = Vec::new();
    for _ in 0..32 {
        let catalog = catalog.clone();
        tasks.push(tokio::spawn(async move {
            for _ in 0..50 {
                catalog.record_view("products", "concurrent", 1, ViewKind::Full);
                catalog.record_view("products", "concurrent", 1, ViewKind::Range);
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    catalog.shutdown_view_counter().await.unwrap();

    let counts = catalog
        .view_counts(
            ViewFilter {
                processor: Some(IMAGE_PROCESSOR_ID.to_owned()),
                namespace: Some("products".into()),
                resource_id: Some("concurrent".into()),
                slot: Some(1),
            },
            catalog.dropped_view_events.load(Ordering::Relaxed),
        )
        .await
        .unwrap();
    assert_eq!(counts.full_gets, 1_600);
    assert_eq!(counts.range_gets, 1_600);
    assert_eq!(counts.dropped_events_since_startup, 0);
}

#[tokio::test]
async fn view_counts_survive_catalog_reopen() {
    let directory = tempfile::tempdir().expect("temporary catalog directory");
    let path = directory.path().join("catalog.sqlite3");
    let catalog = StorageCatalog::open(&path).expect("catalog should open");
    catalog.start_view_counter_worker().unwrap();
    catalog.record_view("products", "durable", 1, ViewKind::Full);
    catalog.record_view("products", "durable", 1, ViewKind::Range);
    catalog.shutdown_view_counter().await.unwrap();
    drop(catalog);

    let reopened = StorageCatalog::open(&path).expect("catalog should reopen");
    let counts = reopened
        .view_counts(
            ViewFilter {
                processor: Some(IMAGE_PROCESSOR_ID.to_owned()),
                namespace: Some("products".into()),
                resource_id: Some("durable".into()),
                slot: Some(1),
            },
            0,
        )
        .await
        .unwrap();
    assert_eq!(counts.full_gets, 1);
    assert_eq!(counts.range_gets, 1);
}

#[tokio::test]
async fn view_counts_are_partitioned_by_processor_and_support_resources_without_slots() {
    let (_directory, catalog) = test_catalog();
    catalog.start_view_counter_worker().unwrap();
    catalog.record_processor_view("video", "products", "845", None, ViewKind::Full);
    catalog.record_processor_view("xml", "products", "845", None, ViewKind::Range);
    catalog.record_view("products", "845", 1, ViewKind::NotModified);
    catalog
        .reset_view_counts("products", "845", Some(1))
        .await
        .unwrap();
    catalog.shutdown_view_counter().await.unwrap();

    let video = catalog
        .view_counts(
            ViewFilter {
                processor: Some("video".into()),
                namespace: Some("products".into()),
                resource_id: Some("845".into()),
                slot: None,
            },
            0,
        )
        .await
        .unwrap();
    assert_eq!(video.scope.processor.as_deref(), Some("video"));
    assert_eq!(video.full_gets, 1);
    assert_eq!(video.range_gets, 0);
    assert_eq!(video.not_modified_gets, 0);

    let all_processors = catalog
        .view_counts(
            ViewFilter {
                processor: None,
                namespace: Some("products".into()),
                resource_id: Some("845".into()),
                slot: None,
            },
            0,
        )
        .await
        .unwrap();
    assert_eq!(all_processors.full_gets, 1);
    assert_eq!(all_processors.range_gets, 1);
    assert_eq!(all_processors.not_modified_gets, 0);
    assert_eq!(all_processors.total_get_requests, 2);

    catalog
        .begin_scan("image-only-reconciliation")
        .await
        .unwrap();
    catalog
        .finish_scan("image-only-reconciliation")
        .await
        .unwrap();
    let video_after_image_scan = catalog
        .view_counts(
            ViewFilter {
                processor: Some("video".into()),
                namespace: Some("products".into()),
                resource_id: Some("845".into()),
                slot: None,
            },
            0,
        )
        .await
        .unwrap();
    assert_eq!(video_after_image_scan.full_gets, 1);
}

#[tokio::test]
async fn view_counts_migration_assigns_existing_rows_to_image_processor() {
    let directory = tempfile::tempdir().expect("temporary catalog directory");
    let path = directory.path().join("catalog.sqlite3");
    let connection = Connection::open(&path).expect("legacy catalog should open");
    connection
        .execute_batch(
            "CREATE TABLE storage_view_counts (
                    namespace TEXT NOT NULL,
                    resource_id TEXT NOT NULL,
                    slot INTEGER NOT NULL,
                    full_gets INTEGER NOT NULL DEFAULT 0,
                    range_gets INTEGER NOT NULL DEFAULT 0,
                    not_modified_gets INTEGER NOT NULL DEFAULT 0,
                    updated_at_ms INTEGER NOT NULL,
                    PRIMARY KEY(namespace, resource_id, slot)
                );
                INSERT INTO storage_view_counts VALUES ('products','845',1,4,2,1,12345);",
        )
        .expect("legacy schema and row should be created");
    drop(connection);

    let catalog = StorageCatalog::open(&path).expect("legacy catalog should migrate");
    let counts = catalog
        .view_counts(
            ViewFilter {
                processor: Some(IMAGE_PROCESSOR_ID.to_owned()),
                namespace: Some("products".into()),
                resource_id: Some("845".into()),
                slot: Some(1),
            },
            0,
        )
        .await
        .unwrap();
    assert_eq!(counts.full_gets, 4);
    assert_eq!(counts.range_gets, 2);
    assert_eq!(counts.not_modified_gets, 1);
    assert_eq!(counts.last_updated_at_ms, Some(12345));
}

#[tokio::test]
async fn completed_inventory_drops_view_counts_for_removed_storage_objects() {
    let (_directory, catalog) = test_catalog();
    catalog.start_view_counter_worker().unwrap();
    catalog.record_view("products", "removed", 1, ViewKind::Full);
    catalog.shutdown_view_counter().await.unwrap();

    catalog.begin_scan("empty-current-scan").await.unwrap();
    catalog.finish_scan("empty-current-scan").await.unwrap();
    let counts = catalog
        .view_counts(
            ViewFilter {
                processor: Some(IMAGE_PROCESSOR_ID.to_owned()),
                namespace: Some("products".into()),
                resource_id: Some("removed".into()),
                slot: None,
            },
            0,
        )
        .await
        .unwrap();
    assert_eq!(counts.total_get_requests, 0);
}

#[test]
fn view_counter_queue_is_bounded_and_reports_dropped_events() {
    let (_directory, catalog) = test_catalog();
    for index in 0..VIEW_QUEUE_CAPACITY {
        catalog.record_view("products", &index.to_string(), 1, ViewKind::Full);
    }
    assert_eq!(catalog.dropped_view_events.load(Ordering::Relaxed), 0);
    catalog.record_view("products", "overflow", 1, ViewKind::Full);
    assert_eq!(catalog.dropped_view_events.load(Ordering::Relaxed), 1);
}

#[test]
fn findings_cursor_is_url_safe_and_validated() {
    let encoded = encode_findings_cursor("products/845/01.webp", "output_size_exceeds_policy");
    assert!(encoded.bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert_eq!(
        decode_findings_cursor(&encoded).unwrap(),
        (
            "products/845/01.webp".to_string(),
            "output_size_exceeds_policy".to_string()
        )
    );
    assert!(decode_findings_cursor("bad-cursor").is_err());
}

#[test]
fn processor_filters_accept_future_processor_slugs_only() {
    assert!(api::validate_processor_id("image").is_ok());
    assert!(api::validate_processor_id("video").is_ok());
    assert!(api::validate_processor_id("xml-v2").is_ok());
    assert!(api::validate_processor_id("").is_err());
    assert!(api::validate_processor_id("Video").is_err());
    assert!(api::validate_processor_id("video/xml").is_err());
    assert!(api::validate_processor_id(&"a".repeat(65)).is_err());
}

#[tokio::test]
async fn aggregates_usage_at_global_namespace_resource_and_slot_scopes() {
    let (_directory, catalog) = test_catalog();
    catalog.begin_scan("scan-one").await.unwrap();
    catalog
        .upsert_batch(
            "scan-one",
            vec![
                inventory_object("products/845/01.webp", "products", "845", 1, 100),
                inventory_object("products/845/02.webp", "products", "845", 2, 200),
                inventory_object("products/846/01.webp", "products", "846", 1, 300),
                inventory_object("avatars/1/01.webp", "avatars", "1", 1, 400),
            ],
        )
        .await
        .unwrap();
    catalog.finish_scan("scan-one").await.unwrap();

    let global = catalog
        .usage(
            UsageFilter {
                namespace: None,
                resource_id: None,
                slot: None,
            },
            3600,
        )
        .await
        .unwrap();
    assert_eq!((global.object_count, global.total_bytes), (4, 1000));
    assert!(!global.stale);

    let namespace = catalog
        .usage(
            UsageFilter {
                namespace: Some("products".into()),
                resource_id: None,
                slot: None,
            },
            3600,
        )
        .await
        .unwrap();
    assert_eq!((namespace.object_count, namespace.total_bytes), (3, 600));

    let resource = catalog
        .usage(
            UsageFilter {
                namespace: Some("products".into()),
                resource_id: Some("845".into()),
                slot: None,
            },
            3600,
        )
        .await
        .unwrap();
    assert_eq!((resource.object_count, resource.total_bytes), (2, 300));

    let slot = catalog
        .usage(
            UsageFilter {
                namespace: Some("products".into()),
                resource_id: Some("845".into()),
                slot: Some(2),
            },
            3600,
        )
        .await
        .unwrap();
    assert_eq!((slot.object_count, slot.total_bytes), (1, 200));
}

#[tokio::test]
async fn mutation_journal_updates_usage_idempotently_for_slot_and_resource_changes() {
    let (_directory, catalog) = test_catalog();
    catalog.begin_scan("baseline").await.unwrap();
    catalog
        .upsert_batch(
            "baseline",
            vec![
                inventory_object("products/845/01.webp", "products", "845", 1, 100),
                inventory_object("products/845/02.webp", "products", "845", 2, 200),
            ],
        )
        .await
        .unwrap();
    catalog.finish_scan("baseline").await.unwrap();

    catalog
        .journal_mutation(
            "put-1".into(),
            "PUT",
            "products".into(),
            "845".into(),
            Some(1),
        )
        .await
        .unwrap();
    let mut changed = inventory_object("products/845/01.webp", "products", "845", 1, 150);
    changed.etag = Some("v2".into());
    catalog
        .apply_mutation(
            "put-1".into(),
            "products".into(),
            "845".into(),
            Some(1),
            Some(changed.clone()),
        )
        .await
        .unwrap();
    catalog
        .apply_mutation(
            "put-1".into(),
            "products".into(),
            "845".into(),
            Some(1),
            Some(changed),
        )
        .await
        .unwrap();
    let usage = catalog
        .usage(
            UsageFilter {
                namespace: Some("products".into()),
                resource_id: Some("845".into()),
                slot: None,
            },
            3600,
        )
        .await
        .unwrap();
    assert_eq!((usage.object_count, usage.total_bytes), (2, 350));

    catalog
        .journal_mutation(
            "delete-slot".into(),
            "DELETE",
            "products".into(),
            "845".into(),
            Some(2),
        )
        .await
        .unwrap();
    catalog
        .apply_mutation(
            "delete-slot".into(),
            "products".into(),
            "845".into(),
            Some(2),
            None,
        )
        .await
        .unwrap();
    catalog
        .journal_mutation(
            "delete-resource".into(),
            "DELETE",
            "products".into(),
            "845".into(),
            None,
        )
        .await
        .unwrap();
    catalog
        .apply_mutation(
            "delete-resource".into(),
            "products".into(),
            "845".into(),
            None,
            None,
        )
        .await
        .unwrap();
    let usage = catalog
        .usage(
            UsageFilter {
                namespace: Some("products".into()),
                resource_id: Some("845".into()),
                slot: None,
            },
            3600,
        )
        .await
        .unwrap();
    assert_eq!((usage.object_count, usage.total_bytes), (0, 0));
    assert!(catalog.pending_mutations().await.unwrap().is_empty());
}

#[tokio::test]
async fn journal_entries_remain_pending_until_catalog_reconciliation() {
    let (_directory, catalog) = test_catalog();
    catalog
        .journal_mutation(
            "pending-op".into(),
            "POST",
            "products".into(),
            "845".into(),
            Some(1),
        )
        .await
        .unwrap();
    let pending = catalog.pending_mutations().await.unwrap();
    assert_eq!(
        pending,
        vec![(
            "pending-op".into(),
            "POST".into(),
            "products".into(),
            "845".into(),
            Some(1)
        )]
    );
}

#[tokio::test]
async fn live_mutations_are_counted_before_the_first_full_inventory_finishes() {
    let (_directory, catalog) = test_catalog();
    catalog
        .journal_mutation(
            "first-post".into(),
            "POST",
            "products".into(),
            "845".into(),
            Some(1),
        )
        .await
        .unwrap();
    catalog
        .apply_mutation(
            "first-post".into(),
            "products".into(),
            "845".into(),
            Some(1),
            Some(inventory_object(
                "products/845/01.webp",
                "products",
                "845",
                1,
                123,
            )),
        )
        .await
        .unwrap();
    let usage = catalog
        .usage(
            UsageFilter {
                namespace: None,
                resource_id: None,
                slot: None,
            },
            3600,
        )
        .await
        .unwrap();
    assert_eq!((usage.object_count, usage.total_bytes), (1, 123));
    assert!(usage.stale);
    assert_eq!(usage.scan_status, "never");
}

#[tokio::test]
async fn verification_cache_requires_the_same_object_version_and_policy() {
    let (_directory, catalog) = test_catalog();
    let mut object = inventory_object("products/845/01.webp", "products", "845", 1, 123);
    object.etag = Some("etag-v1".into());
    catalog
        .record_verification(
            object.clone(),
            "policy-v1".into(),
            "compliant".into(),
            json!({"format":"webp"}),
        )
        .await
        .unwrap();
    assert!(
        catalog
            .verification_matches(&object, "policy-v1".into())
            .await
            .unwrap()
    );
    assert!(
        !catalog
            .verification_matches(&object, "policy-v2".into())
            .await
            .unwrap()
    );
    let mut changed = object.clone();
    changed.etag = Some("etag-v2".into());
    assert!(
        !catalog
            .verification_matches(&changed, "policy-v1".into())
            .await
            .unwrap()
    );
    changed.etag = object.etag.clone();
    changed.size_bytes += 1;
    assert!(
        !catalog
            .verification_matches(&changed, "policy-v1".into())
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn only_a_successful_completed_scan_removes_stale_objects() {
    let (_directory, catalog) = test_catalog();
    catalog.begin_scan("first").await.unwrap();
    catalog
        .upsert_batch(
            "first",
            vec![inventory_object(
                "products/845/01.webp",
                "products",
                "845",
                1,
                100,
            )],
        )
        .await
        .unwrap();
    catalog.finish_scan("first").await.unwrap();

    catalog.begin_scan("interrupted").await.unwrap();
    catalog
        .upsert_batch(
            "interrupted",
            vec![inventory_object(
                "products/845/01.webp",
                "products",
                "845",
                1,
                999,
            )],
        )
        .await
        .unwrap();
    catalog.fail_scan("interrupted", "test interruption").await;
    let after_failure = catalog
        .usage(
            UsageFilter {
                namespace: None,
                resource_id: None,
                slot: None,
            },
            3600,
        )
        .await
        .unwrap();
    assert_eq!(
        (after_failure.object_count, after_failure.total_bytes),
        (1, 100)
    );
    assert_eq!(after_failure.scan_status, "failed");

    catalog.begin_scan("empty-success").await.unwrap();
    catalog.finish_scan("empty-success").await.unwrap();
    let after_success = catalog
        .usage(
            UsageFilter {
                namespace: None,
                resource_id: None,
                slot: None,
            },
            3600,
        )
        .await
        .unwrap();
    assert_eq!(after_success.object_count, 0);
    assert_eq!(after_success.scan_status, "complete");
}

#[tokio::test]
async fn audit_checkpoints_findings_and_retains_the_inventory_it_started_from() {
    let (_directory, catalog) = test_catalog();
    catalog.begin_scan("audit-source").await.unwrap();
    catalog
        .upsert_batch(
            "audit-source",
            vec![
                inventory_object("products/845/01.webp", "products", "845", 1, 100),
                inventory_object("products/845/02.webp", "products", "845", 2, 200),
            ],
        )
        .await
        .unwrap();
    catalog.finish_scan("audit-source").await.unwrap();

    let snapshot = AuditPolicySnapshot {
        default_max_input_bytes: 1024,
        default_max_output_bytes: 100,
        default_output_width: 1024,
        default_output_height: 1024,
        profiles: HashMap::new(),
        namespace_profiles: HashMap::new(),
    };
    catalog
        .create_audit(
            "audit-1".into(),
            AuditScope {
                namespace: Some("products".into()),
                resource_id: None,
                slot: None,
            },
            snapshot,
            "fingerprint".into(),
        )
        .await
        .unwrap();
    let (scan_id, scope, _, cursor) = catalog.audit_payload("audit-1".into()).await.unwrap();
    assert_eq!(scan_id, "audit-source");
    let batch = catalog
        .audit_objects(scan_id.clone(), scope.clone(), cursor)
        .await
        .unwrap();
    assert_eq!(batch.len(), 2);
    catalog
        .record_audit_result(
            "audit-1".into(),
            batch[0].clone(),
            AuditObjectResult::Finding(
                "output_size_exceeds_policy".into(),
                json!({"size_bytes":100}),
            ),
        )
        .await
        .unwrap();
    let (_, _, _, cursor) = catalog.audit_payload("audit-1".into()).await.unwrap();
    assert_eq!(cursor.as_deref(), Some("products/845/01.webp"));
    let next = catalog.audit_objects(scan_id, scope, cursor).await.unwrap();
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].key, "products/845/02.webp");
    catalog
        .record_audit_result(
            "audit-1".into(),
            batch[1].clone(),
            AuditObjectResult::Finding("dimensions_exceed_policy".into(), json!({"width":2048})),
        )
        .await
        .unwrap();

    catalog.begin_scan("new-inventory").await.unwrap();
    catalog.finish_scan("new-inventory").await.unwrap();
    let retained = catalog
        .audit_objects("audit-source".into(), AuditScope::default(), None)
        .await
        .unwrap();
    assert_eq!(retained.len(), 2);

    let page = catalog
        .audit_findings("audit-1".into(), None, 1)
        .await
        .unwrap();
    assert_eq!(page.findings.len(), 1);
    assert_eq!(page.findings[0].code, "output_size_exceeds_policy");
    let cursor = page
        .next_cursor
        .expect("second finding should have a cursor");
    let (key, code) = decode_findings_cursor(&cursor).unwrap();
    let next_page = catalog
        .audit_findings("audit-1".into(), Some((key, code)), 1)
        .await
        .unwrap();
    assert_eq!(next_page.findings.len(), 1);
    assert_eq!(next_page.findings[0].code, "dimensions_exceed_policy");
}

#[tokio::test]
async fn scheduled_reconciliation_indexes_local_filesystem_objects() {
    let directory = tempfile::tempdir().expect("temporary inventory directory");
    let root = directory.path().join("objects");
    let mut options = HashMap::new();
    options.insert("root".to_string(), root.to_string_lossy().into_owned());
    let operator = Operator::via_iter("fs", options).expect("filesystem operator");
    operator
        .write("products/845/01.webp", vec![1_u8; 123])
        .await
        .unwrap();
    operator
        .write("products/845/readme.txt", vec![1_u8; 99])
        .await
        .unwrap();
    operator
        .write("avatars/1/03.webp", vec![2_u8; 77])
        .await
        .unwrap();

    let catalog = StorageCatalog::open(directory.path().join("catalog.sqlite3")).unwrap();
    let scheduler = JobScheduler::open(
        directory.path().join("jobs.sqlite3"),
        SchedulerConfig {
            idle_seconds: 0,
            ..SchedulerConfig::default()
        },
    )
    .unwrap();
    jobs::register_inventory_handler(
        &scheduler,
        catalog.clone(),
        operator,
        Arc::new(ActivityTracker::default()),
        0,
        None,
    )
    .await
    .unwrap();
    let mut job = NewJob::system(INVENTORY_JOB_QUEUE, INVENTORY_JOB_KIND, Value::Null);
    job.dedupe_key = Some("test-local-reconcile".to_string());
    let job_id = scheduler.store().enqueue(job).await.unwrap();
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let runtime = scheduler.start(Arc::new(ActivityTracker::default()), ready);

    let mut completed = false;
    for _ in 0..100 {
        if scheduler
            .store()
            .get(job_id.clone())
            .await
            .unwrap()
            .is_some_and(|job| job.status == JobStatus::Succeeded)
        {
            completed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    runtime.shutdown(Duration::from_secs(1)).await;
    assert!(completed, "inventory job should complete");
    let result = catalog
        .usage(
            UsageFilter {
                namespace: None,
                resource_id: None,
                slot: None,
            },
            3600,
        )
        .await
        .unwrap();
    assert_eq!((result.object_count, result.total_bytes), (2, 200));
}
