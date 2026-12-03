//! Batched persistent resource-view counters.

use super::*;

pub(super) async fn view_counter_worker(
    connection: Arc<Mutex<Connection>>,
    mut events: mpsc::Receiver<ViewEvent>,
) {
    let mut interval = tokio::time::interval(VIEW_FLUSH_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut pending = HashMap::<ViewKey, ViewDelta>::new();
    let mut pending_events = 0usize;

    loop {
        tokio::select! {
            event = events.recv() => {
                let Some(event) = event else {
                    if let Err(error) = flush_view_deltas(&connection, &mut pending).await {
                        tracing::error!(error=%error, "could not flush image view counts during worker shutdown");
                    }
                    break;
                };
                match event {
                    ViewEvent::Read { key, kind } => {
                        let delta = pending.entry(key).or_default();
                        match kind {
                            ViewKind::Full => delta.full_gets = delta.full_gets.saturating_add(1),
                            ViewKind::Range => delta.range_gets = delta.range_gets.saturating_add(1),
                            ViewKind::NotModified => delta.not_modified_gets = delta.not_modified_gets.saturating_add(1),
                        }
                        pending_events = pending_events.saturating_add(1);
                        if pending_events >= VIEW_FLUSH_BATCH_SIZE {
                            if let Err(error) = flush_view_deltas(&connection, &mut pending).await {
                                tracing::warn!(error=%error, "could not flush batched image view counts; will retry");
                            } else {
                                pending_events = 0;
                            }
                        }
                    }
                    ViewEvent::Reset { processor, namespace, resource_id, slot, reply } => {
                        pending.retain(|key, _| {
                            key.processor != processor
                                || key.namespace != namespace
                                || key.resource_id != resource_id
                                || slot.is_some_and(|slot| key.slot != Some(slot))
                        });
                        pending_events = count_pending_view_events(&pending);
                        let flush_result = flush_view_deltas(&connection, &mut pending).await;
                        if flush_result.is_ok() {
                            pending_events = 0;
                        }
                        let delete_result = reset_view_rows(
                            connection.clone(), processor, namespace, resource_id, slot,
                        ).await;
                        let result = flush_result.and(delete_result);
                        let _ = reply.send(result);
                    }
                    ViewEvent::Shutdown(reply) => {
                        let result = flush_view_deltas(&connection, &mut pending).await;
                        let _ = reply.send(result);
                        break;
                    }
                }
            }
            _ = interval.tick() => {
                if let Err(error) = flush_view_deltas(&connection, &mut pending).await {
                    tracing::warn!(error=%error, "could not flush image view counts; will retry");
                } else {
                    pending_events = 0;
                }
            }
        }
    }
}

fn count_pending_view_events(pending: &HashMap<ViewKey, ViewDelta>) -> usize {
    pending.values().fold(0usize, |total, delta| {
        total.saturating_add(
            delta
                .full_gets
                .saturating_add(delta.range_gets)
                .saturating_add(delta.not_modified_gets)
                .min(usize::MAX as u64) as usize,
        )
    })
}

pub(super) fn ensure_view_counts_schema(connection: &Connection) -> Result<(), String> {
    let has_processor_column = {
        let mut statement = connection
            .prepare("PRAGMA table_info(storage_view_counts)")
            .map_err(|error| error.to_string())?;
        let columns = statement
            .query_map([], |row| row.get::<_, String>(1))
            .map_err(|error| error.to_string())?;
        let mut found = false;
        for column in columns {
            if column.map_err(|error| error.to_string())? == "processor" {
                found = true;
                break;
            }
        }
        found
    };

    if !has_processor_column {
        connection
            .execute_batch(
                "ALTER TABLE storage_view_counts RENAME TO storage_view_counts_legacy;
                CREATE TABLE storage_view_counts (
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
                INSERT INTO storage_view_counts(
                    processor, namespace, resource_id, slot, full_gets,
                    range_gets, not_modified_gets, updated_at_ms
                ) SELECT 'image', namespace, resource_id, slot, full_gets,
                    range_gets, not_modified_gets, updated_at_ms
                    FROM storage_view_counts_legacy;
                DROP TABLE storage_view_counts_legacy;",
            )
            .map_err(|error| error.to_string())?;
    }

    connection
        .execute_batch(
            "CREATE INDEX IF NOT EXISTS storage_view_counts_by_resource
                ON storage_view_counts(processor, namespace, resource_id, slot);",
        )
        .map_err(|error| error.to_string())
}

async fn flush_view_deltas(
    connection: &Arc<Mutex<Connection>>,
    pending: &mut HashMap<ViewKey, ViewDelta>,
) -> Result<(), String> {
    if pending.is_empty() {
        return Ok(());
    }
    let batch = pending.clone();
    run_db(connection.clone(), move |connection| {
        let transaction = connection.unchecked_transaction()?;
        for (key, delta) in batch {
            transaction.execute(
                "INSERT INTO storage_view_counts(processor,namespace,resource_id,slot,full_gets,range_gets,not_modified_gets,updated_at_ms) VALUES (?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT(processor,namespace,resource_id,slot) DO UPDATE SET full_gets=storage_view_counts.full_gets+excluded.full_gets,range_gets=storage_view_counts.range_gets+excluded.range_gets,not_modified_gets=storage_view_counts.not_modified_gets+excluded.not_modified_gets,updated_at_ms=excluded.updated_at_ms",
                params![
                    key.processor,
                    key.namespace,
                    key.resource_id,
                    key.slot.unwrap_or(0),
                    delta.full_gets.min(i64::MAX as u64) as i64,
                    delta.range_gets.min(i64::MAX as u64) as i64,
                    delta.not_modified_gets.min(i64::MAX as u64) as i64,
                    now_ms(),
                ],
            )?;
        }
        transaction.commit()?;
        Ok(())
    })
    .await?;
    pending.clear();
    Ok(())
}

async fn reset_view_rows(
    connection: Arc<Mutex<Connection>>,
    processor: String,
    namespace: String,
    resource_id: String,
    slot: Option<u8>,
) -> Result<(), String> {
    run_db(connection, move |connection| {
        if let Some(slot) = slot {
            connection.execute(
                "DELETE FROM storage_view_counts WHERE processor=?1 AND namespace=?2 AND resource_id=?3 AND slot=?4",
                params![processor, namespace, resource_id, slot],
            )?;
        } else {
            connection.execute(
                "DELETE FROM storage_view_counts WHERE processor=?1 AND namespace=?2 AND resource_id=?3",
                params![processor, namespace, resource_id],
            )?;
        }
        Ok(())
    })
    .await
}
