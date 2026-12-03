# Reliability and Recovery

## Current reliability boundary

Each Core owns local SQLite/WAL state and its job dispatcher. OpenDAL storage
holds objects; jobs can additionally use durable staging objects. The
SQLite-to-storage workflow is not one distributed transaction. Durable job
delivery is at-least-once: lease expiry, crash recovery, or retry can execute a
handler again. Idempotency keys, attempt generations, conditional replacement,
and reconciliation reduce duplicate effects, but they do not guarantee
exactly-once execution for arbitrary external side effects.

## Health and availability

`/health/live` reports process liveness. `/health/ready` checks lifecycle state
and a bounded OpenDAL storage operation. It does not currently prove that the
SQLite job/catalog databases are healthy, that a worker is registered, or that
all queues are draining. There are no published SLO, RTO, RPO, or availability
guarantees yet. Operators should define these against their own deployment and
monitor Core logs, readiness, HTTP failures, queue progress, disk, memory, and
storage health.

## Backup and restore procedure

1. Stop or quiesce Core gracefully so it stops claiming jobs and closes its
   SQLite connections. Stop workers that can still write to the same staging
   namespace.
2. Back up every configured SQLite database and its sidecars as a consistent
   set. With Core stopped, use SQLite's online backup mechanism or copy the
   database together with any remaining `-wal`/`-shm` sidecars. Never copy only
   the main database file while it is live in WAL mode.
3. Snapshot/copy the corresponding object-storage data, including durable job,
   Tus, transfer, and worker-result staging prefixes that are enabled. Keep
   database and storage snapshots from a known coordinated point where
   possible.
4. Restore both into an isolated deployment first. Check SQLite integrity,
   configuration paths/credentials, storage access, readiness, and pending job
   recovery before accepting traffic.
5. Compare catalog totals with a completed inventory/reconciliation. Review
   failed or repeatedly retried jobs before deleting staging or old backups.

The project does not currently automate backups, retention, or restore drills.
Back up secrets/configuration separately and protect them as credentials.
Restoring a database and storage snapshot from different points in time can
produce missing objects or stale catalog/job state.

## Failure windows and behavior

| Failure point | Expected recovery/remaining limitation |
| --- | --- |
| Before mutation journal is persisted | Request has not begun the external storage mutation |
| After journal, before/while storage mutation | Pending journal entry is replayed/reconciled; storage outcome may need inspection |
| Storage changed, before catalog journal completion | Reconciliation applies catalog changes; external storage and SQLite are not atomic |
| Worker disappears before result | Assignment lease expires and durable source can be reassigned; stale output is fenced by attempt-specific staging/publication checks |
| Crash during final copy/verify/delete sequence | Durable dependent jobs resume/retry; inspect staging and destination if storage operations were partially successful |
| Shutdown deadline expires during work | Request/task may be interrupted; durable job remains lease-recoverable, synchronous requests are not durable jobs |
| SQLite or storage volume is lost | Restore from operator backups; no built-in replication or automated restore is provided |

## Testing gaps and maturity work

Existing Rust and smoke tests exercise several concurrent storage failures,
cancellation, restart, and MinIO recovery paths. They are not yet a systematic
fault-injection matrix for every boundary between SQLite commits and external
storage effects. Before claiming stronger reliability, add deterministic
failure injection at each boundary, verify idempotent replay, test restore
drills, and define operational SLO/RTO/RPO and capacity alerts.
