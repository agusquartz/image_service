[← Back to README](../README.md)

# Architecture

---

This document describes the current project structure, module responsibilities, request flows, and architectural principles.

## Deployment and Isolation Model

The service is designed as a dedicated deployment: one running service instance serves one customer or operating organization. Its API key, read/write policies, rate limits, processing settings, and storage configuration apply to that whole instance. A dedicated instance gives each customer a separate application failure and maintenance boundary, and allows separate storage credentials and data locations.

An ERP can use that instance for multiple ERP tenants by assigning one or more stable namespaces to each tenant. Separate namespaces can represent categories such as products and user profiles. They are logical partitions chosen by the ERP and do not create service identities or access-control boundaries. The ERP backend must authorize each user and derive the selected namespace from that authenticated identity. Deployments that share a host, cluster, network, or storage system still depend on those shared components. See [Tenant Partitioning](tenant-partitioning.md) for request examples and limits.

---

## Project Structure

```text
src/main.rs                       # Minimal executable entry point
crates/
├── file-core/src/                # HTTP, auth, config, storage, lifecycle, use cases
│   ├── auth.rs
│   ├── config.rs                   # AppConfig façade and settings assembly
│   ├── config/
│   │   ├── cache.rs                # Cache headers and public URL
│   │   ├── jobs.rs                # Durable jobs and storage catalog settings
│   │   ├── observability.rs        # Metrics and rate limits
│   │   ├── parsing.rs              # Shared environment parsers and bounds
│   │   ├── processing.rs           # Image limits and namespace profiles
│   │   ├── security.rs             # API key, auth policies, slots, presigning
│   │   ├── storage.rs              # OpenDAL backend configuration
│   │   └── transfers.rs            # Upload/download admission and timeouts
│   ├── router.rs
│   ├── state.rs
│   ├── images/                   # Image API and storage adapters; enabled by `image-api`
│   ├── worker_dispatch.rs        # Image worker adapter; protocol payloads stay generic
│   └── storage_usage/            # Catalog, HTTP API, system jobs, view counts, tests
├── processor-contract/src/       # Generic processor request/result contract
├── processor-image/src/          # Decode, bounded resize, WebP encoding
├── job-scheduler/src/            # SQLite/WAL store and bounded runtime dispatcher
├── worker-protocol/src/          # Versioned worker/job/storage-reference DTOs
└── worker-runtime/src/           # Separate image-worker executable
```

The layout follows a simple rule:

> HTTP-specific code should remain at the edge of the application. Image processing and storage should not depend on Axum.

## Cargo Workspace and Features

The architecture in this development branch is an evolution from the
image-centered `v0.1.0` production baseline, not a claim about what that release
contains. The motivation and trade-offs are recorded in
[ADR 0000](adr/0000-file-infrastructure-architecture.md).

The existing root `file_infrastructure` binary delegates startup to the generic
`file-core` crate. The default `images` feature enables the current image routes
and the `processor-image` crate, preserving service behavior and configuration
by default. The image processor implements the shared `Processor` contract;
the Core retains HTTP
admission, the bounded Tokio blocking-pool handoff, storage, and response
handling.

The root package forwards image API, in-process processor, protocol, and worker
features to Core. The `images` feature preserves the original all-in-one build.
The `workers` feature includes the image API and worker dispatch without linking
`processor-image`, so the image processor can run in a separate executable.
Supported builds are checked in CI:

```text
default (`images`)                 image API plus in-process image processor
--no-default-features              core, health/readiness, optional metrics, durable job catalog
--no-default-features --features worker-protocol
                                   core, durable job catalog, protocol types, no local processor
--no-default-features --features workers
                                   image API plus authenticated worker dispatch; no in-process processor
--no-default-features --features images,workers
                                   image API, local processor, and worker dispatch with local fallback
--no-default-features --features all
                                   same as images,workers plus explicit protocol feature
```

The separate `worker-runtime` package builds `image-worker` and links
`processor-image`. A worker-only deployment runs `file_infrastructure` Core with
`--no-default-features --features workers` and the separate `image-worker`
binary. Core must have `IMAGE_WORKERS_ENABLED=true`; it fails startup otherwise
because this build has no local processor. A build with `images,workers` may
process locally if no eligible worker is registered.

The `worker-protocol` crate defines versioned registration, job, result, and
`StorageRef` data types for image, video, document, and blob capabilities. The
`job-scheduler` crate provides a durable SQLite/WAL catalog and bounded
in-process dispatcher. When storage usage reporting is enabled, `file-core`
registers `storage.catalog`, `storage.inventory`, `storage.verify`,
`storage.maintenance`, and `storage.audit` queues. Image builds also register
`image.processing` for the explicit asynchronous image-job API and
`image.publication` for durable copy and cleanup jobs. A separate
SQLite catalog keeps completed inventory, the
mutation journal, verification state, and audit findings. HTTP mutations update
usage totals promptly; periodic inventory discovers changes made directly in
LocalFS or S3. Verification skips decoding when object validators and the
effective policy fingerprint are unchanged. Repairable violations are
reprocessed in low-priority jobs with conditional publication and post-write
verification. With the `workers` feature, Core exposes authenticated
registration, long-poll, staged-input, and result routes for `image-worker`.
On the same host, it serves only these routes over an owner-only Unix-domain
socket. For a remote worker, Core exposes the same HTTP routes on its TCP
listener when no socket path is configured; the worker connects over verified
HTTPS through a trusted TLS proxy. The separate worker runtime fetches
input from Core and writes processed output to shared LocalFS/S3-compatible
storage staging. Core keeps durable job state, then queues one job to copy the
staged output to its final key and another to verify object sizes and delete
staging. This keeps image bytes out of Core during final publication. A no-image build can run the generic
job catalog, but cannot register image storage handlers.

### Current Runtime and Optional Worker Dispatch

The running service handles HTTP requests in `file-core` and persists results
through OpenDAL. Depending on Cargo features, image processing runs through the
in-process `Processor` implementation or the separate `image-worker`. Tokio's
blocking-pool handoff and image-processing admission limit bound CPU-heavy
local work. Normal `/api/images/...` operations remain synchronous. With a
worker configured, Core awaits its result before completing the HTTP response;
the worker protocol is asynchronous internally, but does not change the
synchronous HTTP contract. The explicit
`/api/image-jobs/...` API streams source bytes to private durable staging,
records a processing job in SQLite/WAL, and returns a job ID; a bounded local
dispatcher processes it and exposes a narrow job status endpoint. When the
`workers` feature and runtime setting are enabled, this durable image queue can
use a separate worker process. Core can be built with only the worker path, or
with both paths for local fallback.

The optional `worker-protocol` feature compiles versioned worker DTOs. The
durable scheduler stores recurring interval definitions and job queue, kind,
payload, policy snapshot, dependencies, lease, retry, progress, and result state
in SQLite/WAL. Due schedules materialize idempotent jobs; the in-memory
dispatcher claims only a bounded number and recovers expired leases after
restart. System background work waits for a quiet HTTP period and can also be
restricted to a daily UTC window. Staged image-processing jobs bypass the
quiet-period gate so accepted uploads can complete during traffic, but remain
bounded by scheduler concurrency, upload-memory admission, and the processor
semaphore; they still obey readiness, leases, retries, and an optional UTC
window. With `IMAGE_STORAGE_USAGE_ENABLED=true`, the
service journals POST/PUT/DELETE before calling OpenDAL and applies the
resulting catalog update before a successful HTTP response. Pending journal
entries are recovered into `storage.catalog` after restart. The recurring
inventory streams object listings and promotes a completed scan only after the
full listing succeeds, then queues candidates for verification. Verification
records policy compliance and schedules repairable violations; maintenance
reprocesses one captured image version and uses conditional writes to avoid
replacing a newer upload. Usage queries read only the catalog and never list
storage on the request path. Direct storage edits become visible after
reconciliation. Both synchronous `/api/images/...` processing and durable
`/api/image-jobs/...` processing can dispatch to the separate worker runtime.
The synchronous handler waits for the worker's result using a request-scoped
oneshot channel; the durable image-job handler records its progress in the
SQLite/WAL catalog and retains its retry/recovery behavior. If `image-inprocess`
was compiled, Core falls back to its local processor when no worker is
available. A worker-only build has no such fallback and requires a registered
worker for processing.
Assignment leases and buffers are transient, while the source, durable job
identity, attempts, and final publication remain Core-owned. Core retries an
expired or interrupted assignment from the durable staged source. The local
transport is HTTP over a Unix-domain socket and relies on filesystem
permissions plus the worker bearer token. Remote workers use verified HTTPS;
optional client certificates can authenticate them to a trusted TLS proxy,
while Core still checks its separate bearer token. Core itself currently
accepts plain HTTP from that proxy and must be network-isolated from other
clients. Heartbeats keep long-running workers registered; reconnects use
backoff and workers register again after a Core restart. Cross-Core
coordination remains a future extension.
The Core and worker must share the configured storage backend. The worker writes
only its per-attempt result under the reserved `__image_worker_results/` prefix;
Core uses OpenDAL copy/stat/delete operations to publish and clean it. The
cleanup job checks destination and staging lengths before deletion. Core does
not reread and rehash the full output, so it trusts the worker process and
storage credentials inside the deployment boundary.

See [Background Jobs](jobs.md) for the current registered work, scheduling
gates, persistence and recovery behavior, and guidance for adding internal
handlers.

### Generic processor contract

`processor-contract` describes work common to file processors: source bytes,
declared media type, generic output limits, opaque capability options, queue
wait time, output bytes/media type, and opaque result metadata. It does not
encode image dimensions, decoder allocation limits, or WebP policy.
`processor-image` owns and validates its image-specific options through the
opaque options value. The Core's image adapter translates image policy into
those options and interprets returned image metadata. Other processors can
define their own option and metadata schemas without changing the shared
contract. The worker wire protocol carries the same generic envelope and is
currently version 4; protocol changes must be versioned and coordinated with
worker deployments. The in-process contract still carries a materialized
`Bytes` input. This is a simple fit for the current bounded image workload, but
it is not a streaming execution contract for very large files: the complete
compressed source must be resident in memory when the processor is called, in
addition to decoder and output memory. Keep this path for bounded, smaller
inputs with configurable input and concurrency limits. Do not replace it with a
stream-only contract prematurely; image decoders may still need substantial
decoded-pixel memory.

Before introducing large-file capabilities such as video, add a second,
format-neutral input form that can refer to a durable staged object and expose
bounded asynchronous reads to processors. Keep `Bytes` as the convenient path
for small inputs. The Core should own staging lifetime, recovery, and cleanup;
the processor should read the staged source incrementally where its codec
allows it. This avoids forcing every processor to buffer the entire compressed
file without claiming that decoding itself uses constant memory. Measure both
compressed-input and decoded-working memory when setting capacity limits.

---

---

## Layer Responsibilities

The current architecture is divided into five main layers with a separate process-lifecycle boundary.

### HTTP Layer

Files:

```text
router.rs
health.rs
auth.rs
observability.rs
rate_limit.rs
images/handler/
images/multipart.rs
```

Responsibilities:

- Define routes.
- Preserve `/health` as a liveness-compatible route and provide separate liveness and storage-readiness probes.
- Extract path parameters.
- Read request headers.
- Parse multipart requests.
- Apply independent read/write bearer-authentication policies.
- Enforce per-source-IP read/write rate limits before handlers run; shared NAT/proxy addresses share the budget.
- Add request IDs, structured request logs, and low-cardinality metrics.
- Expose Prometheus metrics at `/metrics` when enabled, with independent authentication enabled by default.
- Convert application results into HTTP responses.
- Set response headers.

The HTTP layer should not implement image compression or storage backend operations directly.
Synchronous multipart input is received through the Core transfer manager: it
counts actual bytes, keeps up to `IMAGE_UPLOAD_MEMORY_THRESHOLD_BYTES` in a
bounded buffer, and spills larger bodies into private `__image_transfer/`
staging before processing. The absolute configured input limit remains in
force. After receive completes, the service reserves the whole source size and
loads it for image decoding; staging bounds request reception, not decoder
memory. Temporary transfer objects are removed on success, failure, timeout,
or request cancellation. Async jobs use their separate `__image_jobs/` prefix.

### Process Lifecycle

Files: root `src/main.rs`, `file-core/src/lib.rs`, `server.rs`, and lifecycle state in `state.rs`.

`main.rs` loads `.env` and delegates startup to `file_core::run`, which builds the Tokio runtime with a bounded shutdown wait. `server.rs` handles SIGTERM/SIGINT, marks the shared lifecycle state as not ready, and asks Axum to stop accepting connections and drain active requests until the configured deadline. Readiness checks the configured OpenDAL backend; liveness only reports whether the process is running.

### Application / Service Layer

File:

```text
images/service.rs
```

Responsibilities:

- Coordinate the image upload use case.
- Coordinate image retrieval, deletion, metadata stat, and resource listing.
- Call the reduction layer.
- Call the storage layer.
- Build the final public image URL.
- Produce response DTOs.

The service layer represents application behavior rather than transport or infrastructure details.

### Image Processing Layer

File:

```text
processor-image/src/lib.rs
```

Responsibilities:

- Detect the real image format from bytes.
- Verify that the declared MIME type matches the detected format.
- Apply decoder safety limits.
- Resolve the optional namespace processing profile, inheriting unspecified values from global configuration.
- Decode source images.
- Preserve a fully validated WebP unchanged when its orientation is normal, both dimensions are within policy bounds, and its bytes fit the output limit.
- Encode non-WebP inputs to WebP; re-encode WebP only when output dimensions or byte limits require it.
- Reduce WebP quality.
- Preserve dimensions within both maximum bounds; when either is exceeded, center-crop to the configured aspect ratio and downscale only if needed to fit.
- Enforce the final output-size target.
- Move CPU-heavy work away from the async executor.
- Respect the image-processing concurrency limit.

This crate has no knowledge of HTTP routes, namespaces, storage backends, or Axum. Its synchronous `Processor` contract is called by the Core through `spawn_blocking`; the Core owns admission and concurrency permits.

Conceptually:

```text
source bytes -> detect format/MIME -> decode and validate
                                      |
                                      v
                              check output policy
                               /             \
           compliant static WebP             needs adjustment
                    |                         |
                    v                         v
           reuse original bytes        bounded resize/encode
                               \             /
                                v           v
                                 stored WebP
```

### Storage Layer

File:

```text
images/store.rs
```

Responsibilities:

- Convert ImageKey into a backend-independent object key.
- Stream full or byte-range image reads through OpenDAL without collecting the
  complete response in a `Vec`.
- Write image bytes through OpenDAL.
- Delete image objects through OpenDAL.
- Read object metadata with `stat` and list slots under a resource prefix.
- Coordinate uploads and deletes per resource in-process. Uploads capture resource/slot generations before consuming the body; a later slot or resource delete invalidates older uploads before they can publish.
- Read GET bodies as metadata/body snapshots. The resource lock excludes this process's writes/deletes; backends with conditional-read support also use the metadata ETag as `If-Match`.
- Confirm conditional GET validators before returning a bodyless response: S3-compatible stores issue a one-byte conditional range read, while LocalFS rechecks metadata under the resource lock.
- Generate presigned read requests only when the backend advertises that capability.
- Translate storage backend errors into application errors.

Example object key:

```text
products/845/01.webp
```

No compression logic belongs in this layer.

The operation coordinator is an in-memory consistency mechanism for one service process. It serializes publication/deletion for the same resource and keeps unrelated resources independent. The SQLite mutation journal records service writes for catalog recovery, but does not coordinate multiple replicas or make OpenDAL and SQLite one transaction. See [Background Jobs](jobs.md) for recovery and consistency details.

### Configuration and Shared State

Configuration is assembled by `config.rs` into the existing `AppConfig` used
by the application. Domain-specific environment parsing lives in `config/`:
storage, image processing, security, observability, transfer limits, durable
jobs/catalog, and cache/public URL settings each have a focused module. Shared
parsers keep boolean, integer, and bounds handling consistent.

This is an internal organization change. It preserves the existing environment
variable names, defaults, validation, and `AppConfig` fields so other Core
modules and existing deployments keep the same behavior.

Files:

```text
config.rs and config/*.rs
state.rs
```

Responsibilities:

- Load environment variables.
- Define processing limits.
- Configure the storage backend and backend-specific options.
- Configure authentication.
- Configure concurrency.
- Configure the public base URL.
- Configure presigned URL lifetime and optional cache headers.
- Construct dependencies shared by handlers.

---

---

## Upload Flow

An upload request follows this path:

```text
Client
  |
  | POST (create) / PUT (replace) multipart/form-data
  v
Router
  |
  v
Upload Handler
  |
  +----> Write authentication
  |
  +----> Path validation / ImageKey
  |
  +----> Multipart extraction
  +----> Bounded RAM buffer, then private staging above configured threshold
  |
  v
File Infrastructure
  |
  v
Reduction Layer
  |
  +----> Detect format
  +----> Verify MIME
  +----> Decode with safety limits
  +----> Keep compliant static WebP bytes unchanged
  +----> Otherwise center-crop only if either dimension exceeds its maximum, then downscale only if needed
  +----> Encode non-WebP, or re-encode WebP if limits require it
  +----> Reduce quality/dimensions only as needed for the byte limit
  |
  v
Storage Layer
  |
  +----> Build backend-independent object key
  +----> Write through OpenDAL
  |
  v
UploadResponse
  |
  v
JSON response
```

A successful upload response looks like:

```json
{
  "namespace": "products",
  "resource_id": "845",
  "slot": 2,
  "url": "/api/images/products/845/2",
  "size_bytes": 183421
}
```

If `IMAGE_PUBLIC_BASE_URL` is configured:

```dotenv
IMAGE_PUBLIC_BASE_URL=https://images.example.com
```

the URL becomes:

```json
{
  "url": "https://images.example.com/api/images/products/845/2"
}
```

---

---

## Fetch Flow

Retrieval is intentionally much simpler:

```text
Client
  |
  | GET
  v
Router
  |
  v
Fetch Handler
  |
  +----> Path validation / ImageKey
  |
  v
File Infrastructure
  |
  v
Storage Layer
  |
  v
WebP bytes
  |
  v
HTTP response
```

The response includes:

```text
Content-Type: image/webp
X-Content-Type-Options: nosniff
```

## Delete, HEAD, and Resource Listing

These operations use the same validated `ImageKey` and OpenDAL-backed storage boundary:

- `DELETE /api/images/{namespace}/{resource_id}/{slot}` follows `IMAGE_WRITE_AUTH` (required by default) and treats a missing object as a successful idempotent delete.
- `DELETE /api/images/{namespace}/{resource_id}` follows `IMAGE_WRITE_AUTH` and deletes recursively under the exact resource prefix. OpenDAL keeps directory and object-prefix details inside the storage layer; empty and missing resources are idempotent.
- `HEAD /api/images/{namespace}/{resource_id}/{slot}` calls `stat` to return content type and length without reading image bytes.
- `GET /api/images/{namespace}/{resource_id}` lists existing `NN.webp` slots under the resource prefix in ascending order, includes available storage metadata, and returns `max_creatable_slot`. The list includes existing slots above `IMAGE_MAX_SLOTS` so lowering the limit never hides stored images. OpenDAL normalizes LocalFS and object-storage listing behavior before it reaches the application layer.

`IMAGE_READ_AUTH` and `IMAGE_WRITE_AUTH` independently control bearer authentication; both default to `required`, and startup requires `IMAGE_API_KEY` for either required policy. `GETMETHOD_AUTH` has been removed. `/health` remains public. `/metrics` is optional (`IMAGE_METRICS_ENABLED=false` by default) and has its own `IMAGE_METRICS_AUTH=true` default; startup requires an API key if metrics are enabled and metrics authentication remains on.
`/health/live` is independent of storage, while `/health/ready` performs a bounded storage probe. The legacy `/health` route aliases liveness.

---

---

## Design Principles

The project intentionally follows a few architectural rules.

### Handlers stay small

Handlers should deal primarily with HTTP concerns.

They should not contain WebP algorithms, storage backend logic, or complex business behavior.

### Processing is transport-independent

The reduction code receives image bytes and metadata and returns processed bytes.

This makes the processing layer usable from:

- HTTP handlers.
- Background jobs.
- CLI tools.
- Batch imports.
- Message-queue consumers.

without rewriting the image algorithm.

### Storage is an infrastructure concern

The application service asks storage to read or write an image.

The rest of the application should not care whether those bytes ultimately live on:

- Local disk.
- Amazon S3.
- MinIO.
- Cloudflare R2.
- Azure Blob Storage.
- Google Cloud Storage.

The current implementation provides filesystem and S3/S3-compatible
storage through OpenDAL. Additional backends can be introduced without
changing the application service or HTTP layers.

### Configuration has a stable facade

Runtime and processing settings are assembled into `AppConfig`; environment
parsing is split into focused `config/` modules. Keep that boundary stable so
handlers and infrastructure consume validated settings instead of parsing
environment variables independently.

---
