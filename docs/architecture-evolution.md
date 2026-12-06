# Architecture and Evolution Strategy

## Current direction

The project is file infrastructure with image processing as its first
implemented capability. Keep HTTP/authentication, durable coordination,
processing capability, worker transport, and storage adapters at explicit
boundaries. Image-specific policy belongs in the image processor and its Core
adapter, not in the generic processor envelope. See
[Architecture](architecture.md) and ADRs in [docs/adr](adr/README.md).

## Adding a processor

1. Define its capability-owned input options, validation, output metadata, and
   resource needs.
2. Reuse typed generic contract fields for cross-capability guarantees such as
   output-byte bounds; do not add format-specific fields to the common request.
3. Add an in-process implementation only when the capability should be linked
   into the Core build; otherwise add a worker implementation and versioned
   protocol payload.
4. Define staging, output publication, idempotency, retry/fencing, observability,
   and cleanup behavior before exposing HTTP endpoints.
5. Add focused tests for malformed input, cancellation, memory limits, replay,
   stale attempts, storage failure, and configuration compatibility.

## Compatibility and migrations

Preserve current environment defaults unless a documented breaking change is
approved. Treat serialized worker messages and SQLite schemas as persisted
contracts: version wire changes, migrate database schemas transactionally,
test mixed-version rollout behavior, and document rollback requirements. Avoid
silently reinterpreting old job payloads; keep handlers for old persisted kinds
until their records are migrated or safely retired.

## Scaling boundaries

The scheduler/catalog and rate limits are local to one Core process. Multiple
Core instances can be deployed as isolated instances, but they do not share a
job catalog or coordinate leases. A worker currently attaches to one configured
Core and uses the same storage backend; UDS supports same-host workers and
verified HTTPS through a trusted TLS proxy supports remote workers. This worker
transport does not make the scheduler distributed. Consider shared scheduling,
workers serving multiple Cores, distributed quotas, or a different database
only when measured requirements justify the added consistency and operational
model. Do not infer horizontal coordination from object-storage sharing alone.

## Internal module growth

Keep public crate and API boundaries stable while splitting large modules by
responsibility and invariant. `storage_usage` separates catalog persistence,
HTTP handlers, jobs, view counters, and tests; `job-scheduler` separates storage
operations from runtime dispatch. Prefer cohesive internal modules over adding
crates solely to reduce line counts. Each module should state what state it
owns and which invariants it maintains.
