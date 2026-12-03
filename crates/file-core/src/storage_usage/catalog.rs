//! SQLite catalog queries and mutation journal operations.

use super::*;

impl StorageCatalog {
    pub(crate) fn open(path: impl AsRef<Path>) -> Result<Self, String> {
        let path = path.as_ref();
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            std::fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .mode(0o600)
                .open(path)
                .map_err(|error| error.to_string())?;
        }
        let connection = Connection::open(path).map_err(|error| error.to_string())?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
                .map_err(|error| error.to_string())?;
        }
        connection
            .pragma_update(None, "journal_mode", "WAL")
            .map_err(|error| error.to_string())?;
        connection
            .pragma_update(None, "synchronous", "FULL")
            .map_err(|error| error.to_string())?;
        connection
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS storage_objects (
                    scan_id TEXT NOT NULL,
                    object_key TEXT NOT NULL,
                    namespace TEXT NOT NULL,
                    resource_id TEXT NOT NULL,
                    slot INTEGER NOT NULL,
                    size_bytes INTEGER NOT NULL,
                    etag TEXT,
                    modified_at TEXT,
                    PRIMARY KEY(scan_id, object_key)
                );
                CREATE INDEX IF NOT EXISTS storage_objects_scope
                    ON storage_objects(scan_id, namespace, resource_id, slot);
                CREATE TABLE IF NOT EXISTS storage_audits (
                    id TEXT PRIMARY KEY,
                    job_id TEXT,
                    scan_id TEXT NOT NULL,
                    scope_json TEXT NOT NULL,
                    policy_json TEXT NOT NULL,
                    policy_fingerprint TEXT NOT NULL,
                    inventory_completed_ms INTEGER,
                    status TEXT NOT NULL,
                    cursor_key TEXT,
                    inspected INTEGER NOT NULL DEFAULT 0,
                    compliant INTEGER NOT NULL DEFAULT 0,
                    violations INTEGER NOT NULL DEFAULT 0,
                    changed INTEGER NOT NULL DEFAULT 0,
                    errors INTEGER NOT NULL DEFAULT 0,
                    created_at_ms INTEGER NOT NULL,
                    updated_at_ms INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS storage_audits_scan ON storage_audits(scan_id);
                CREATE TABLE IF NOT EXISTS storage_audit_findings (
                    audit_id TEXT NOT NULL REFERENCES storage_audits(id) ON DELETE CASCADE,
                    object_key TEXT NOT NULL,
                    code TEXT NOT NULL,
                    observed_json TEXT NOT NULL,
                    created_at_ms INTEGER NOT NULL,
                    PRIMARY KEY(audit_id, object_key, code)
                );
                CREATE INDEX IF NOT EXISTS storage_audit_findings_page
                    ON storage_audit_findings(audit_id, object_key, code);
                CREATE TABLE IF NOT EXISTS storage_mutation_journal (
                    operation_id TEXT PRIMARY KEY,
                    method TEXT NOT NULL,
                    namespace TEXT NOT NULL,
                    resource_id TEXT NOT NULL,
                    slot INTEGER,
                    status TEXT NOT NULL DEFAULT 'pending',
                    created_at_ms INTEGER NOT NULL,
                    applied_at_ms INTEGER
                );
                CREATE INDEX IF NOT EXISTS storage_mutation_pending
                    ON storage_mutation_journal(status, created_at_ms);
                CREATE TABLE IF NOT EXISTS storage_verification_state (
                    object_key TEXT PRIMARY KEY,
                    namespace TEXT NOT NULL,
                    resource_id TEXT NOT NULL,
                    size_bytes INTEGER NOT NULL,
                    etag TEXT,
                    policy_fingerprint TEXT NOT NULL,
                    status TEXT NOT NULL,
                    observed_json TEXT NOT NULL,
                    verified_at_ms INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS storage_catalog_state (
                    id INTEGER PRIMARY KEY CHECK(id = 1),
                    scan_status TEXT NOT NULL,
                    last_scan_id TEXT,
                    last_completed_scan_id TEXT,
                    last_scan_started_ms INTEGER,
                    last_scan_completed_ms INTEGER,
                    last_error TEXT
                );
                CREATE TABLE IF NOT EXISTS storage_view_counts (
                    processor TEXT NOT NULL DEFAULT 'image',
                    namespace TEXT NOT NULL,
                    resource_id TEXT NOT NULL,
                    slot INTEGER NOT NULL DEFAULT 0,
                    full_gets INTEGER NOT NULL DEFAULT 0,
                    range_gets INTEGER NOT NULL DEFAULT 0,
                    not_modified_gets INTEGER NOT NULL DEFAULT 0,
                    updated_at_ms INTEGER NOT NULL,
                    PRIMARY KEY(processor, namespace, resource_id, slot)
                );
                INSERT OR IGNORE INTO storage_catalog_state(id, scan_status)
                    VALUES (1, 'never');
                UPDATE storage_catalog_state SET last_completed_scan_id='live-incremental'
                    WHERE id=1 AND last_completed_scan_id IS NULL;",
            )
            .map_err(|error| error.to_string())?;
        ensure_view_counts_schema(&connection)?;
        let (view_events, view_receiver) = mpsc::channel(VIEW_QUEUE_CAPACITY);
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
            view_events,
            view_receiver: Arc::new(Mutex::new(Some(view_receiver))),
            dropped_view_events: Arc::new(AtomicU64::new(0)),
        })
    }

    pub(crate) fn start_view_counter_worker(&self) -> Result<(), String> {
        let receiver = self
            .view_receiver
            .lock()
            .map_err(|_| "view counter receiver lock poisoned".to_string())?
            .take();
        if let Some(receiver) = receiver {
            tokio::spawn(view_counter_worker(self.connection.clone(), receiver));
        }
        Ok(())
    }

    pub(crate) fn record_view(&self, namespace: &str, resource_id: &str, slot: u8, kind: ViewKind) {
        self.record_processor_view(IMAGE_PROCESSOR_ID, namespace, resource_id, Some(slot), kind);
    }

    /// Enqueue a successful GET response count for any processor producer.
    pub(crate) fn record_processor_view(
        &self,
        processor: &str,
        namespace: &str,
        resource_id: &str,
        slot: Option<u8>,
        kind: ViewKind,
    ) {
        let event = ViewEvent::Read {
            key: ViewKey {
                processor: processor.to_owned(),
                namespace: namespace.to_owned(),
                resource_id: resource_id.to_owned(),
                slot,
            },
            kind,
        };
        if self.view_events.try_send(event).is_err() {
            self.dropped_view_events.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(super) async fn reset_view_counts(
        &self,
        namespace: &str,
        resource_id: &str,
        slot: Option<u8>,
    ) -> Result<(), String> {
        self.reset_processor_view_counts(IMAGE_PROCESSOR_ID, namespace, resource_id, slot)
            .await
    }

    /// Reset one processor's counters after a successful deletion.
    pub(crate) async fn reset_processor_view_counts(
        &self,
        processor: &str,
        namespace: &str,
        resource_id: &str,
        slot: Option<u8>,
    ) -> Result<(), String> {
        let (reply, response) = oneshot::channel();
        self.view_events
            .send(ViewEvent::Reset {
                processor: processor.to_owned(),
                namespace: namespace.to_owned(),
                resource_id: resource_id.to_owned(),
                slot,
                reply,
            })
            .await
            .map_err(|_| "view counter worker is not running".to_string())?;
        response
            .await
            .map_err(|_| "view counter worker stopped before resetting counts".to_string())?
    }

    pub(crate) async fn shutdown_view_counter(&self) -> Result<(), String> {
        let (reply, response) = oneshot::channel();
        self.view_events
            .send(ViewEvent::Shutdown(reply))
            .await
            .map_err(|_| "view counter worker is not running".to_string())?;
        response
            .await
            .map_err(|_| "view counter worker stopped before flushing counts".to_string())?
    }

    pub(crate) async fn journal_mutation(
        &self,
        operation_id: String,
        method: &'static str,
        namespace: String,
        resource_id: String,
        slot: Option<u8>,
    ) -> Result<(), String> {
        let connection = self.connection.clone();
        run_db(connection, move |connection| {
            connection.execute(
                "INSERT OR IGNORE INTO storage_mutation_journal(operation_id,method,namespace,resource_id,slot,status,created_at_ms) VALUES (?1,?2,?3,?4,?5,'pending',?6)",
                params![operation_id, method, namespace, resource_id, slot, now_ms()],
            )?;
            Ok(())
        }).await
    }

    pub(super) async fn pending_mutations(
        &self,
    ) -> Result<Vec<(String, String, String, String, Option<u8>)>, String> {
        let connection = self.connection.clone();
        run_db(connection, move |connection| {
            let mut statement = connection.prepare("SELECT operation_id,method,namespace,resource_id,slot FROM storage_mutation_journal WHERE status='pending' ORDER BY created_at_ms LIMIT 500")?;
            statement.query_map([], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?)))?.collect::<Result<Vec<_>,_>>()
        }).await
    }

    pub(crate) async fn apply_mutation(
        &self,
        operation_id: String,
        namespace: String,
        resource_id: String,
        slot: Option<u8>,
        object: Option<InventoryObject>,
    ) -> Result<(), String> {
        let connection = self.connection.clone();
        run_db(connection, move |connection| {
            let transaction = connection.unchecked_transaction()?;
            let scan_ids = {
                let mut statement = transaction.prepare("SELECT last_completed_scan_id FROM storage_catalog_state WHERE id=1 UNION SELECT last_scan_id FROM storage_catalog_state WHERE id=1 AND scan_status='running'")?;
                statement.query_map([], |row| row.get::<_, Option<String>>(0))?.collect::<Result<Vec<_>,_>>()?
            };
            for scan_id in scan_ids.into_iter().flatten() {
                if let Some(object) = &object {
                    transaction.execute(
                        "INSERT INTO storage_objects(scan_id,object_key,namespace,resource_id,slot,size_bytes,etag,modified_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT(scan_id,object_key) DO UPDATE SET size_bytes=excluded.size_bytes,etag=excluded.etag,modified_at=excluded.modified_at",
                        params![scan_id,object.key,object.namespace,object.resource_id,object.slot,object.size_bytes,object.etag,object.modified_at],
                    )?;
                } else if let Some(slot) = slot {
                    transaction.execute("DELETE FROM storage_objects WHERE scan_id=?1 AND namespace=?2 AND resource_id=?3 AND slot=?4", params![scan_id,namespace,resource_id,slot])?;
                } else {
                    transaction.execute("DELETE FROM storage_objects WHERE scan_id=?1 AND namespace=?2 AND resource_id=?3", params![scan_id,namespace,resource_id])?;
                }
            }
            if let Some(object) = object {
                transaction.execute("DELETE FROM storage_verification_state WHERE object_key=?1", [&object.key])?;
            } else if let Some(slot) = slot {
                transaction.execute("DELETE FROM storage_verification_state WHERE object_key=?1", [format!("{namespace}/{resource_id}/{slot:02}.webp")])?;
            } else {
                transaction.execute("DELETE FROM storage_verification_state WHERE namespace=?1 AND resource_id=?2", params![namespace,resource_id])?;
            }
            transaction.execute("UPDATE storage_mutation_journal SET status='applied',applied_at_ms=?2 WHERE operation_id=?1", params![operation_id,now_ms()])?;
            transaction.commit()?;
            Ok(())
        }).await
    }

    pub(super) async fn record_verification(
        &self,
        object: InventoryObject,
        fingerprint: String,
        status: String,
        observed: Value,
    ) -> Result<(), String> {
        let connection = self.connection.clone();
        run_db(connection, move |connection| {
            connection.execute("INSERT INTO storage_verification_state(object_key,namespace,resource_id,size_bytes,etag,policy_fingerprint,status,observed_json,verified_at_ms) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9) ON CONFLICT(object_key) DO UPDATE SET namespace=excluded.namespace,resource_id=excluded.resource_id,size_bytes=excluded.size_bytes,etag=excluded.etag,policy_fingerprint=excluded.policy_fingerprint,status=excluded.status,observed_json=excluded.observed_json,verified_at_ms=excluded.verified_at_ms", params![object.key,object.namespace,object.resource_id,object.size_bytes,object.etag,fingerprint,status,observed.to_string(),now_ms()])?;
            Ok(())
        }).await
    }

    pub(super) async fn verification_matches(
        &self,
        object: &InventoryObject,
        fingerprint: String,
    ) -> Result<bool, String> {
        let connection = self.connection.clone();
        let key = object.key.clone();
        let size = object.size_bytes;
        let etag = object.etag.clone();
        run_db(connection, move |connection| {
            let matches: bool = connection.query_row("SELECT EXISTS(SELECT 1 FROM storage_verification_state WHERE object_key=?1 AND size_bytes=?2 AND etag IS ?3 AND policy_fingerprint=?4)", params![key,size,etag,fingerprint], |row| row.get(0))?;
            Ok(matches)
        }).await
    }

    pub(super) async fn begin_scan(&self, scan_id: &str) -> Result<(), String> {
        let connection = self.connection.clone();
        let scan_id = scan_id.to_string();
        run_db(connection, move |connection| {
            let active_scan: Option<String> = connection.query_row(
                "SELECT last_scan_id FROM storage_catalog_state WHERE id=1 AND scan_status='running'",
                [],
                |row| row.get(0),
            ).optional()?;
            if active_scan.as_deref().is_some_and(|active| active != scan_id) {
                return Err(rusqlite::Error::ExecuteReturnedResults);
            }
            connection.execute(
                "UPDATE storage_catalog_state SET scan_status='running', last_scan_id=?1, last_scan_started_ms=?2, last_error=NULL WHERE id=1",
                params![scan_id, now_ms()],
            )?;
            Ok(())
        }).await
    }

    pub(super) async fn upsert_batch(
        &self,
        scan_id: &str,
        batch: Vec<InventoryObject>,
    ) -> Result<(), String> {
        if batch.is_empty() {
            return Ok(());
        }
        let connection = self.connection.clone();
        let scan_id = scan_id.to_string();
        run_db(connection, move |connection| {
            let transaction = connection.unchecked_transaction()?;
            for object in batch {
                transaction.execute(
                    "INSERT INTO storage_objects(scan_id, object_key, namespace, resource_id, slot, size_bytes, etag, modified_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) ON CONFLICT(scan_id, object_key) DO UPDATE SET namespace=excluded.namespace, resource_id=excluded.resource_id, slot=excluded.slot, size_bytes=excluded.size_bytes, etag=excluded.etag, modified_at=excluded.modified_at",
                    params![scan_id, object.key, object.namespace, object.resource_id, object.slot, object.size_bytes, object.etag, object.modified_at],
                )?;
            }
            transaction.commit()?;
            Ok(())
        }).await
    }

    pub(super) async fn finish_scan(&self, scan_id: &str) -> Result<(), String> {
        let connection = self.connection.clone();
        let scan_id = scan_id.to_string();
        run_db(connection, move |connection| {
            let transaction = connection.unchecked_transaction()?;
            transaction.execute(
                "DELETE FROM storage_objects WHERE scan_id <> ?1 AND scan_id NOT IN (SELECT scan_id FROM storage_audits WHERE status IN ('queued','running','retry_wait'))",
                [&scan_id],
            )?;
            transaction.execute(
                "UPDATE storage_catalog_state SET scan_status='complete', last_completed_scan_id=?2, last_scan_completed_ms=?1, last_error=NULL WHERE id=1 AND last_scan_id=?2",
                params![now_ms(), scan_id],
            )?;
            transaction.execute(
                "DELETE FROM storage_view_counts WHERE processor='image' AND NOT EXISTS (SELECT 1 FROM storage_objects WHERE scan_id=?1 AND storage_objects.namespace=storage_view_counts.namespace AND storage_objects.resource_id=storage_view_counts.resource_id AND storage_objects.slot=storage_view_counts.slot)",
                [&scan_id],
            )?;
            transaction.commit()?;
            Ok(())
        }).await
    }

    pub(super) async fn fail_scan(&self, scan_id: &str, error: &str) {
        let connection = self.connection.clone();
        let scan_id = scan_id.to_string();
        let error = error.chars().take(512).collect::<String>();
        let _ = run_db(connection, move |connection| {
            connection.execute(
                "UPDATE storage_catalog_state SET scan_status='failed', last_error=?1 WHERE id=1 AND last_scan_id=?2",
                params![error, scan_id],
            )?;
            Ok(())
        }).await;
    }

    pub(super) async fn usage(
        &self,
        filter: UsageFilter,
        interval_seconds: u64,
    ) -> Result<UsageResponse, String> {
        let connection = self.connection.clone();
        run_db(connection, move |connection| {
        let (object_count, total_bytes): (i64, i64) = connection
            .query_row(
                "SELECT COUNT(*), COALESCE(SUM(size_bytes), 0) FROM storage_objects WHERE scan_id=(SELECT last_completed_scan_id FROM storage_catalog_state WHERE id=1) AND (?1 IS NULL OR namespace=?1) AND (?2 IS NULL OR resource_id=?2) AND (?3 IS NULL OR slot=?3)",
                params![filter.namespace, filter.resource_id, filter.slot],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            ?;
        let (scan_status, started_ms, completed_ms): (String, Option<i64>, Option<i64>) = connection
            .query_row(
                "SELECT scan_status, last_scan_started_ms, last_scan_completed_ms FROM storage_catalog_state WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            ?
            .unwrap_or_else(|| ("never".to_string(), None, None));
        let age_seconds = completed_ms.map(|completed| {
            now_ms().saturating_sub(completed).max(0) as u64 / 1000
        });
        let stale = age_seconds.is_none_or(|age| age > interval_seconds.saturating_mul(2));
        Ok(UsageResponse {
            scope: UsageScope {
                namespace: filter.namespace,
                resource_id: filter.resource_id,
                slot: filter.slot,
            },
            object_count: object_count.max(0) as u64,
            total_bytes: total_bytes.max(0) as u64,
            last_scan_started_at_ms: started_ms,
            last_scan_completed_at_ms: completed_ms,
            scan_status,
            scan_age_seconds: age_seconds,
            stale,
        })
        }).await
    }

    pub(super) async fn view_counts(
        &self,
        filter: ViewFilter,
        dropped_events_since_startup: u64,
    ) -> Result<ViewCountsResponse, String> {
        let connection = self.connection.clone();
        run_db(connection, move |connection| {
            let (full_gets, range_gets, not_modified_gets, updated_at_ms):
                (i64, i64, i64, Option<i64>) = connection.query_row(
                "SELECT COALESCE(SUM(full_gets),0), COALESCE(SUM(range_gets),0), COALESCE(SUM(not_modified_gets),0), MAX(updated_at_ms) FROM storage_view_counts WHERE (?1 IS NULL OR processor=?1) AND (?2 IS NULL OR namespace=?2) AND (?3 IS NULL OR resource_id=?3) AND (?4 IS NULL OR slot=?4)",
                params![filter.processor, filter.namespace, filter.resource_id, filter.slot],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )?;
            let full_gets = full_gets.max(0) as u64;
            let range_gets = range_gets.max(0) as u64;
            let not_modified_gets = not_modified_gets.max(0) as u64;
            Ok(ViewCountsResponse {
                scope: ViewScope {
                    processor: filter.processor,
                    namespace: filter.namespace,
                    resource_id: filter.resource_id,
                    slot: filter.slot,
                },
                full_gets,
                range_gets,
                not_modified_gets,
                total_get_requests: full_gets
                    .saturating_add(range_gets)
                    .saturating_add(not_modified_gets),
                last_updated_at_ms: updated_at_ms,
                dropped_events_since_startup,
                counts_are_approximate: true,
                flush_interval_ms: VIEW_FLUSH_INTERVAL.as_millis() as u64,
            })
        })
        .await
    }

    pub(super) async fn create_audit(
        &self,
        id: String,
        scope: AuditScope,
        snapshot: AuditPolicySnapshot,
        fingerprint: String,
    ) -> Result<(String, Option<i64>), String> {
        let connection = self.connection.clone();
        run_db(connection, move |connection| {
            let (scan_id, completed_ms): (Option<String>, Option<i64>) = connection.query_row(
                "SELECT last_completed_scan_id, last_scan_completed_ms FROM storage_catalog_state WHERE id=1",
                [], |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            if completed_ms.is_none() {
                return Err(rusqlite::Error::QueryReturnedNoRows);
            }
            let scan_id = scan_id.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            let now = now_ms();
            connection.execute(
                "INSERT INTO storage_audits(id, scan_id, scope_json, policy_json, policy_fingerprint, inventory_completed_ms, status, created_at_ms, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'queued', ?7, ?7)",
                params![id, scan_id, serde_json::to_string(&scope).map_err(|_| rusqlite::Error::InvalidQuery)?, serde_json::to_string(&snapshot).map_err(|_| rusqlite::Error::InvalidQuery)?, fingerprint, completed_ms, now],
            )?;
            Ok((scan_id, completed_ms))
        }).await
    }

    pub(super) async fn attach_audit_job(
        &self,
        audit_id: String,
        job_id: String,
    ) -> Result<(), String> {
        let connection = self.connection.clone();
        run_db(connection, move |connection| {
            connection.execute(
                "UPDATE storage_audits SET job_id=?2, updated_at_ms=?3 WHERE id=?1",
                params![audit_id, job_id, now_ms()],
            )?;
            Ok(())
        })
        .await
    }

    pub(super) async fn orphaned_audits(&self) -> Result<Vec<(String, String, String)>, String> {
        let connection = self.connection.clone();
        run_db(connection, move |connection| {
            let mut statement = connection.prepare("SELECT id,scan_id,policy_fingerprint FROM storage_audits WHERE status='queued' AND job_id IS NULL ORDER BY created_at_ms")?;
            statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?.collect::<Result<Vec<_>,_>>()
        }).await
    }

    pub(super) async fn audit_payload(
        &self,
        audit_id: String,
    ) -> Result<(String, AuditScope, AuditPolicySnapshot, Option<String>), String> {
        let connection = self.connection.clone();
        run_db(connection, move |connection| {
            connection.query_row(
                "SELECT scan_id, scope_json, policy_json, cursor_key FROM storage_audits WHERE id=?1",
                [audit_id],
                |row| {
                    let scope: String = row.get(1)?;
                    let policy: String = row.get(2)?;
                    Ok((row.get(0)?, serde_json::from_str(&scope).map_err(|_| rusqlite::Error::InvalidQuery)?, serde_json::from_str(&policy).map_err(|_| rusqlite::Error::InvalidQuery)?, row.get(3)?))
                },
            )
        })
        .await
    }

    pub(super) async fn audit_objects(
        &self,
        scan_id: String,
        scope: AuditScope,
        after: Option<String>,
    ) -> Result<Vec<InventoryObject>, String> {
        let connection = self.connection.clone();
        run_db(connection, move |connection| {
            let mut statement = connection.prepare(
                "SELECT object_key, namespace, resource_id, slot, size_bytes, etag, modified_at FROM storage_objects WHERE scan_id=?1 AND object_key>?2 AND (?3 IS NULL OR namespace=?3) AND (?4 IS NULL OR resource_id=?4) AND (?5 IS NULL OR slot=?5) ORDER BY object_key LIMIT ?6"
            )?;
            let rows = statement.query_map(params![scan_id, after.unwrap_or_default(), scope.namespace, scope.resource_id, scope.slot, AUDIT_BATCH_SIZE as i64], |row| {
                Ok(InventoryObject { key: row.get(0)?, namespace: row.get(1)?, resource_id: row.get(2)?, slot: row.get(3)?, size_bytes: row.get(4)?, etag: row.get(5)?, modified_at: row.get(6)? })
            })?;
            rows.collect::<Result<Vec<_>, _>>()
        }).await
    }

    pub(super) async fn scan_objects(
        &self,
        scan_id: String,
    ) -> Result<Vec<InventoryObject>, String> {
        let connection = self.connection.clone();
        run_db(connection, move |connection| {
            let mut statement = connection.prepare("SELECT object_key,namespace,resource_id,slot,size_bytes,etag,modified_at FROM storage_objects WHERE scan_id=?1 ORDER BY object_key")?;
            statement.query_map([scan_id], |row| Ok(InventoryObject { key:row.get(0)?,namespace:row.get(1)?,resource_id:row.get(2)?,slot:row.get(3)?,size_bytes:row.get(4)?,etag:row.get(5)?,modified_at:row.get(6)? }))?.collect::<Result<Vec<_>,_>>()
        }).await
    }

    pub(super) async fn record_audit_result(
        &self,
        audit_id: String,
        object: InventoryObject,
        result: AuditObjectResult,
    ) -> Result<(), String> {
        let connection = self.connection.clone();
        run_db(connection, move |connection| {
            let transaction = connection.unchecked_transaction()?;
            let (inspected, compliant, violations, changed, errors) = match result {
                AuditObjectResult::Compliant(observed) => {
                    let _ = observed;
                    (1, 1, 0, 0, 0)
                }
                AuditObjectResult::Finding(code, observed) => {
                    transaction.execute("INSERT OR REPLACE INTO storage_audit_findings(audit_id, object_key, code, observed_json, created_at_ms) VALUES (?1, ?2, ?3, ?4, ?5)", params![audit_id, object.key, code, observed.to_string(), now_ms()])?;
                    let inspection_error = i64::from(code == "invalid_or_unsupported_image");
                    (1, 0, 1, 0, inspection_error)
                }
                AuditObjectResult::Uninspectable(code, observed) => {
                    transaction.execute("INSERT OR REPLACE INTO storage_audit_findings(audit_id, object_key, code, observed_json, created_at_ms) VALUES (?1, ?2, ?3, ?4, ?5)", params![audit_id, object.key, code, observed.to_string(), now_ms()])?;
                    (0, 0, 0, 0, 1)
                }
                AuditObjectResult::Changed(observed) => {
                    transaction.execute("INSERT OR REPLACE INTO storage_audit_findings(audit_id, object_key, code, observed_json, created_at_ms) VALUES (?1, ?2, 'object_changed', ?3, ?4)", params![audit_id, object.key, observed.to_string(), now_ms()])?;
                    (0, 0, 0, 1, 0)
                }
            };
            transaction.execute(
                "UPDATE storage_audits SET cursor_key=?2, inspected=inspected+?3, compliant=compliant+?4, violations=violations+?5, changed=changed+?6, errors=errors+?7, status='running', updated_at_ms=?8 WHERE id=?1",
                params![audit_id, object.key, inspected, compliant, violations, changed, errors, now_ms()],
            )?;
            transaction.commit()?;
            Ok(())
        }).await
    }

    pub(super) async fn set_audit_status(
        &self,
        audit_id: String,
        status: &'static str,
    ) -> Result<(), String> {
        let connection = self.connection.clone();
        run_db(connection, move |connection| {
            connection.execute(
                "UPDATE storage_audits SET status=?2, updated_at_ms=?3 WHERE id=?1",
                params![audit_id, status, now_ms()],
            )?;
            Ok(())
        })
        .await
    }

    pub(super) async fn audit_summary(
        &self,
        audit_id: String,
        stale_after_seconds: u64,
    ) -> Result<AuditSummary, String> {
        let connection = self.connection.clone();
        run_db(connection, move |connection| {
            let row = connection.query_row(
                "SELECT a.id,a.job_id,a.scan_id,a.scope_json,a.policy_fingerprint,a.status,a.inspected,a.compliant,a.violations,a.changed,a.errors,a.created_at_ms,a.updated_at_ms,a.inventory_completed_ms FROM storage_audits a WHERE a.id=?1",
                [audit_id], |row| {
                    let scope: String = row.get(3)?;
                    Ok((row.get::<_,String>(0)?,row.get::<_,Option<String>>(1)?,row.get::<_,String>(2)?,serde_json::from_str::<AuditScope>(&scope).map_err(|_|rusqlite::Error::InvalidQuery)?,row.get::<_,String>(4)?,row.get::<_,String>(5)?,row.get::<_,i64>(6)?,row.get::<_,i64>(7)?,row.get::<_,i64>(8)?,row.get::<_,i64>(9)?,row.get::<_,i64>(10)?,row.get::<_,i64>(11)?,row.get::<_,i64>(12)?,row.get::<_,Option<i64>>(13)?))
                }
            )?;
            let (id,job_id,scan_id,scope,fingerprint,status,inspected,compliant,violations,changed,errors,created,updated,completed)=row;
            let stale = completed.is_none_or(|at| now_ms().saturating_sub(at).max(0) as u64 > stale_after_seconds.saturating_mul(1000));
            Ok(AuditSummary { audit_id:id, job_id, status, scope, inventory_scan_id:scan_id, inventory_completed_at_ms:completed, inventory_stale:stale, policy_fingerprint:fingerprint, inspected:inspected.max(0) as u64, compliant:compliant.max(0) as u64, violations:violations.max(0) as u64, changed:changed.max(0) as u64, errors:errors.max(0) as u64, created_at_ms:created, updated_at_ms:updated })
        }).await
    }

    pub(super) async fn audit_findings(
        &self,
        audit_id: String,
        after: Option<(String, String)>,
        limit: usize,
    ) -> Result<AuditFindingsPage, String> {
        let connection = self.connection.clone();
        run_db(connection, move |connection| {
            let exists: bool = connection.query_row("SELECT EXISTS(SELECT 1 FROM storage_audits WHERE id=?1)", [&audit_id], |row| row.get(0))?;
            if !exists { return Err(rusqlite::Error::QueryReturnedNoRows); }
            let (after_key, after_code) = after.unwrap_or_default();
            let mut statement = connection.prepare("SELECT object_key,code,observed_json FROM storage_audit_findings WHERE audit_id=?1 AND (object_key>?2 OR (object_key=?2 AND code>?3)) ORDER BY object_key,code LIMIT ?4")?;
            let rows = statement.query_map(params![audit_id, after_key, after_code, (limit + 1) as i64], |row| {
                let observed: String = row.get(2)?;
                Ok(AuditFinding { object_key: row.get(0)?, code: row.get(1)?, observed: serde_json::from_str(&observed).unwrap_or(Value::Null) })
            })?.collect::<Result<Vec<_>,_>>()?;
            let mut findings = rows;
            let next_cursor = if findings.len() > limit {
                findings.pop();
                findings
                    .last()
                    .map(|item| encode_findings_cursor(&item.object_key, &item.code))
            } else {
                None
            };
            Ok(AuditFindingsPage { audit_id, findings, next_cursor })
        }).await
    }
}
