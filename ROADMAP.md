# Roadmap

[← Back to README](README.md)

The repository is building self-hosted file infrastructure as a service, with
image processing as its first capability. The default `file_infrastructure` build
runs `file-core`, invokes `processor-image` in-process, and stores results
through OpenDAL. Feature-selected builds can omit the in-process processor and
use the separate `image-worker` executable instead:

```text
HTTP
  |
  v
file-core
  |
  +----> processor-contract -> processor-image (in process)
  |
  +----> OpenDAL -> LocalFS or S3-compatible storage
```

The `workers` Cargo feature lets Core dispatch both synchronous image requests
and durable image jobs to a separate `image-worker` process using authenticated
HTTP control messages. Local workers use an owner-restricted UDS; remote workers
use verified HTTPS through a trusted TLS proxy. Synchronous requests await the
worker result before responding; durable jobs retain Core-owned job state and retry behavior. Core owns
the SQLite/WAL job record, lease, retry policy, and staged source. The worker
writes its output to shared storage under a per-attempt staging key; Core then
queues one durable job to copy it to the final key and a dependent job to
verify object sizes and delete the temporary object. The image bytes do not
pass through Core during final publication. Worker assignments and transfer
buffers are transient; after a Core restart, the durable job is reclaimed and
can resume from the output-stage checkpoint. The
`worker-protocol` crate defines the versioned DTOs. The generic durable
SQLite/WAL job catalog and in-process scheduler run storage inventory,
mutation-recovery, verification, maintenance, and policy-audit jobs when
storage usage is enabled. Explicit `/api/image-jobs/...` endpoints also stage
source uploads and enqueue durable image-processing jobs; the existing
`/api/images/...` contract remains synchronous regardless of whether image
processing runs in Core or in a separate worker. Video and other processor
workers, TLS termination inside Core, and cross-Core coordination remain future
work. A remote worker may present a client certificate for validation at the
TLS proxy; Core still requires its worker bearer token.

The project should remain simple where possible. New abstractions should be introduced only when they solve a real deployment or application requirement.

---

## Current Capabilities

The current implementation includes:

```text
HTTP upload                    yes
HTTP fetch                     yes
HTTP HEAD                      yes
HTTP resource listing          yes
HTTP image deletion            yes
HTTP image information         yes
Storage usage reporting        yes (opt-in; persistent inventory and authenticated aggregate queries)
Resource read counts           yes (opt-in; shared processor-scoped catalog/API; image is the current producer)
Storage policy audit           yes (opt-in; durable read-only image checks against captured inventory and policy)
Presigned read URLs            yes (backend capability required)
Cache validators               yes
Upload methods                 POST (create-only), PUT (create or replace)
Async image processing         yes (separate durable staging/job/status API; normal routes stay synchronous)
Synchronous upload staging     yes (bounded receive buffer with configurable threshold and private LocalFS/S3-compatible spill)

Local filesystem storage       yes
S3 storage                     yes
S3-compatible storage          yes

OpenDAL storage abstraction    yes
Runtime-selectable storage     yes
Atomic filesystem writes       yes

WebP reduction                 yes (valid WebP inputs within both maximum output dimensions and byte limit pass through without lossy re-encoding; all inputs are still fully decoded/validated)
Configurable image limits      yes (input/output bytes, output width/height)
Resource safety checks         yes (configuration-sized admission budgets, checked estimates/arithmetic, platform and semaphore bounds; no arbitrary project ceiling)
Supply-chain checks            yes (cargo-deny, Core/worker container scans, separate runtime SPDX SBOM artifacts, SHA-pinned Actions, weekly Dependabot)
Read/write authentication      yes (both private by default; API key required at startup)
Read/write rate limits        yes (per socket IP, configurable fixed windows)
Observability                 yes (JSON tracing logs, request IDs, optional Prometheus metrics)

Delete endpoint                yes
Operational SQLite catalogs    yes (durable jobs; opt-in storage inventory)
Processing profiles            yes (optional namespace-specific WebP settings)
Runtime processing policy      yes (profiles override input/output byte limits and dimensions; omitted fields inherit global settings and built-in defaults)
Cargo workspace                yes (Core, processor contract, image processor, worker protocol, and image-worker runtime crates; default image build remains compatible)
Selective feature builds       yes (image API by default; Core-only, protocol-only, and worker-dispatch variants)
Remote image workers           yes (optional sync and durable-async dispatch over local UDS or verified remote HTTPS; Core owns persistence, retries, publication, verification, and cleanup)
Linux Docker distribution       amd64/arm64 images build in PR checks; versioned GHCR publication is configured and awaits the next version tag
Linux release binaries          amd64/arm64 Core and worker artifacts with checksums are configured; published v0.1.0 baseline contains only the amd64 Core binary
Version-triggered releases      configured for version changes on main; the next versioned release and GHCR publication have not yet been exercised
```

S3-compatible storage can be configured for providers such as MinIO and Cloudflare R2 using provider-specific endpoint and credential settings.

The Docker implementation has passed LocalFS and MinIO smoke tests, including Linux ARM64 and emulated AMD64 containers. Pull-request workflows build Core and worker binaries and runtime images for Linux `amd64` and `arm64`; publication is intentionally limited to versioned releases. The published `v0.1.0` remains the standalone AMD64 production baseline. Before promoting this development line as a release, update the package version deliberately, then verify the release workflow's Linux artifacts, checksums, and multi-architecture GHCR publication.

Storage is implemented through OpenDAL.

The application uses backend-independent image object keys such as:

```text
products/845/01.webp
```

The configured OpenDAL operator determines where those bytes are physically stored.

Conceptually:

```text
File Infrastructure
     |
     v
 ImageStore
     |
     v
OpenDAL Operator
     |
     +----> Filesystem
     |
     +----> S3 / S3-compatible storage
```

This means the HTTP, processing, and application layers do not need to know whether image bytes live on local disk, Amazon S3, or another compatible object store.

---

## Implemented: Processing Profiles

Phase 3 adds optional named WebP processing profiles through `IMAGE_PROCESSING_PROFILES`, assigned to namespaces with `IMAGE_NAMESPACE_PROFILES`. A profile can override only the input byte limit, output byte limit, and maximum output dimensions. Each omitted field inherits its matching global setting, then the built-in default. Namespaces without a profile keep the existing global behavior, so profiles remain opt-in and backward compatible. These are namespace-specific **image processing** rules; they do not configure authentication, allowed source formats, slot limits, storage backend/prefix, quotas, or retention.

Verification covers profile overrides and fallback behavior in unit tests, profile-specific input limits and inherited global limits in LocalFS smoke tests, and namespace profile processing in MinIO smoke tests. The tested Docker containers use ephemeral storage and are removed after the run. See [configuration](docs/configuration.md#per-namespace-processing-profiles) and [deployment testing](docs/deployment.md) for configuration and commands.

## Implemented: Production Hardening

Read and write access are independently controlled by `IMAGE_READ_AUTH` and `IMAGE_WRITE_AUTH`. Both default to `required`; the service refuses to start without `IMAGE_API_KEY` unless each policy is explicitly set to `none`. `GETMETHOD_AUTH` is removed. `/health` remains public. The optional `/metrics` endpoint is controlled by `IMAGE_METRICS_ENABLED` and has independent `IMAGE_METRICS_AUTH=true` protection by default; startup requires the API key when metrics auth is active.

Separate in-process read/write fixed-window rate limits default to 600 and 60 requests per socket IP per 60 seconds. Excess requests receive `429` and `Retry-After`; setting a limit to `0` disables that class. The service emits structured JSON logs through `tracing` to stdout, adds a generated `X-Request-ID` header, and can expose bounded Prometheus HTTP metrics at `/metrics`.

## Implemented: Storage Usage Reporting

When `IMAGE_STORAGE_USAGE_ENABLED=true`, the in-process durable scheduler runs
periodic OpenDAL inventory scans during configured idle periods and exposes
authenticated aggregate queries for all valid image WebP slots, optionally
filtered to a namespace, resource, or slot. The same catalog also stores
authenticated full GET, Range GET, and conditional GET response counts, excluding
HEAD. Counts are approximate, batched, and reset by DELETE; details and loss
limits are documented in the API guide. A separate SQLite/WAL catalog
serves queries without listing the storage backend per request. Scans are
batched and only a fully completed scan replaces the previous snapshot;
failures leave the prior snapshot queryable. The API reports scan status and
freshness because direct external changes to LocalFS or S3 become visible on
the next successful reconciliation. This is not a Prometheus metric and does
not add namespace or resource labels to `/metrics`. See [HTTP API](docs/api.md#storage-usage-reporting) and [configuration](docs/configuration.md#storage-usage-catalog).

## Implemented: Storage Policy Audit

When storage usage is enabled, authenticated callers can start a durable
read-only audit for all indexed image slots or a namespace/resource/slot
scope. The job pins the completed inventory watermark and effective global
plus namespace-profile policy at creation. It decodes objects in batches of
ten, shares the upload memory budget and image processing semaphore, waits for
foreground quiet periods, and checkpoints each object in SQLite. Results expose
compliant, violating, changed, and inspection-error counts; findings are
paginated and retained in the storage catalog. The audit checks WebP format,
animation, output dimensions and bytes, invalid content, and inventory-to-read
changes. It never repairs or rewrites objects. See [HTTP API](docs/api.md#storage-policy-audits), [jobs](docs/jobs.md#registered-work), and [security](docs/security.md#customer-isolation).

## Implemented: Asynchronous Image Processing

The separate `POST`/`PUT /api/image-jobs/{namespace}/{resource_id}/{slot}`
routes stream source uploads to private backend staging, persist a bounded
processing job in SQLite/WAL, and return `202 Accepted` with a job ID. The
authenticated `GET /api/image-jobs/{job_id}` route reports the job state and
result. Existing `/api/images/...` upload routes retain their synchronous
behavior. Image jobs may run during foreground traffic under shared scheduler,
upload-memory, and processing limits; storage inventory and policy jobs keep
their idle gate. Startup removes unreferenced staged sources, while accepted
work survives restarts only when both the stage backend and SQLite job database
are persistent. See [API](docs/api.md#asynchronous-image-processing),
[jobs](docs/jobs.md#asynchronous-image-upload-pipeline), and
[configuration](docs/configuration.md#durable-internal-job-scheduler).

## Future Features and Current Behavior Notes

The sections below record current behavior where it provides context, then list
only remaining work. Implemented APIs and capabilities are not future work;
the `Current Capabilities` table and notes in each section state what is
available today.

Only the explicitly marked future work below is planned; current-behavior notes
are included to make each remaining gap clear.

---

### Storage Evolution

Filesystem and S3-compatible storage are already supported through OpenDAL.

Future storage work should therefore focus on capabilities around the abstraction rather than implementing separate storage modules for every provider.

Possible future improvements include:

- Additional OpenDAL storage services when required.
- Storage migration tooling.
- Storage validation commands.
- Per-namespace storage policies.
- Storage-backend latency and failure telemetry beyond current usage inventory
  and HTTP-level metrics.
- Storage quotas.
- More flexible prefix and per-namespace storage routing. The OpenDAL backend
  root/prefix can already be configured instance-wide through
  `IMAGE_STORAGE_ROOT`.
- Storage lifecycle integration.
- Credential-management improvements.

The current storage path should remain conceptually simple:

```text
ImageKey
   |
   v
backend-independent object key
   |
   v
ImageStore
   |
   v
OpenDAL
```

Provider-specific implementations such as:

```text
local.rs
s3.rs
minio.rs
r2.rs
```

should not be introduced unless OpenDAL cannot provide a required capability.

---

### Processing Policy Beyond Global Output Settings

Global input/output byte limits, maximum output width/height, decoder dimension/allocation limits, and weighted processing-memory admission are runtime-configurable. There are no arbitrary project-defined ceilings; checked arithmetic, platform numeric types, and Tokio's semaphore capacity bound representable configurations. The defaults remain 12,000 pixels, 256 MiB per decoder allocation, and a 1,056 MiB processing budget for two concurrent maximum-size 1024×1024 outputs. These settings do not detect host/cgroup memory, so operators must align them with actual hardware and retain RSS headroom. Images inside both output bounds keep their dimensions; when either bound is exceeded, the service center-crops to the configured aspect ratio and downscales only if needed to fit. If the byte limit cannot be met, output dimensions are further reduced while preserving the cropped aspect ratio. Supported image formats remain compile-time selected.

For example:

```dotenv
IMAGE_MAX_DECODE_ALLOCATION_BYTES=268435456
IMAGE_MAX_DECODE_DIMENSION=12000
IMAGE_PROCESSING_MEMORY_BUDGET_BYTES=1107296256
IMAGE_SUPPORTED_FORMATS=jpeg,png,webp,gif,bmp,tiff
```

This lets the same binary run under different dimension and memory policies without recompilation. Raise the limits only with a matching processing-memory budget and enough host/container headroom.

---

### Configurable Output Formats

The current service always produces WebP.

A future version could support:

```dotenv
IMAGE_OUTPUT_FORMAT=webp
```

with additional choices such as:

```text
webp
avif
jpeg
png
```

Namespace-selected WebP processing profiles are implemented; unmapped namespaces keep the current global settings, and profile fields can override input/output byte limits and maximum output dimensions. Selecting a different output format remains future work.

For example:

```text
products -> WebP, max 400 KiB, 2000 × 2000
avatars  -> WebP, max 100 KiB, 512 × 512
```

---

### More Image Operations

The upload pipeline normalizes source orientation, leaves images within both maximum dimensions untouched, and center-crops only when either bound is exceeded. Further processing capabilities could include:

- Thumbnail generation.
- Additional fixed-size derivatives.
- Maximum-width or maximum-height resizing.
- Crop modes.
- Smart crop.
- Metadata removal.
- Optional metadata retention.
- Transparent-background handling.
- Watermarks.
- Multiple derivatives from a single upload.
- Placeholder generation.
- Blur hashes.
- Dominant-color extraction.

---

### Delete Operations: Implemented Behavior

Implemented:

```text
DELETE /api/images/{namespace}/{resource_id}/{slot}
DELETE /api/images/{namespace}/{resource_id}
```

The operation uses the OpenDAL-backed `ImageStore`, follows `IMAGE_WRITE_AUTH` (required by default), and returns `204 No Content` for both existing and missing slots.

POST, PUT, slot DELETE, and resource DELETE are coordinated per resource inside one service process. Uploads capture resource and slot generations before reading the body; a later delete invalidates an earlier upload so it cannot recreate deleted content after the delete completes. A known duplicate POST is rejected before image parsing, while a final conditional storage write still handles races between concurrent POST requests. Concurrent successful PUTs are ordered by storage publication; the last successful commit determines the stored image. This coordination is in memory, so it does not persist or recover jobs after a restart and does not coordinate separate replicas.

### Resource Listing and HEAD: Implemented Behavior

Implemented APIs:

```text
GET  /api/images/{namespace}/{resource_id}
HEAD /api/images/{namespace}/{resource_id}/{slot}
```

Resource listing returns existing WebP slots in ascending order. HEAD uses storage `stat` and returns content type and length without reading image bytes.

Logical deletion could be introduced separately if ownership, auditing, or retention requirements eventually require metadata persistence.

---

### Resource-Level Operations: Implemented Behavior

Implemented APIs:

```text
GET    /api/images/{namespace}/{resource_id}
DELETE /api/images/{namespace}/{resource_id}
```

These:

- List existing slots in ascending order with available byte size, ETag, and Last-Modified metadata; use the per-image `/info` route for dimensions.
- Remove every object under the exact resource prefix, idempotently.

OpenDAL handles the filesystem directory and object-storage prefix semantics inside the storage layer, outside the HTTP and application layers.

---

### Presigned Read URLs: Implemented Behavior

Implemented at `POST /api/images/{namespace}/{resource_id}/{slot}/presign`. The endpoint signs GET only, uses `IMAGE_PRESIGN_TTL_SECONDS` (default 3600, maximum 604800), and checks OpenDAL's `presign_read` capability. Filesystem storage returns `501 Not Implemented`; presigned writes remain out of scope because they would bypass image processing.

### Metadata: Current API and Future Persistence

On-demand image information is implemented at `GET /api/images/{namespace}/{resource_id}/{slot}/info`. It returns WebP dimensions, size, ETag, and Last-Modified when available. Durable metadata persistence and source-format history remain future work.

Future versions may persist additional metadata such as:

```json
{
  "format": "webp",
  "width": 1280,
  "height": 853,
  "size_bytes": 183421,
  "source_format": "jpeg",
  "created_at": "...",
  "updated_at": "..."
}
```

Metadata storage should remain independent of image-byte storage.

Possible implementations include:

- Sidecar JSON objects.
- SQL database.
- Key-value database.
- Object-store metadata.
- Application-owned database tables.

---

### Cache Configuration: Implemented Behavior and Future Versioned URLs

Image GET and HEAD support ETag/Last-Modified when storage provides them, conditional requests (`If-None-Match`, `If-Modified-Since`) that can return `304 Not Modified`, and single byte ranges with `If-Range`. Valid ranges return `206 Partial Content`; unsatisfiable ranges return `416 Range Not Satisfiable`; unsupported/malformed range sets fall back to `200 OK`. GET streams from an OpenDAL reader in bounded chunks and asks storage for only the requested interval. It does not collect the full object in a `Vec`. `IMAGE_MAX_DOWNLOADS_IN_FLIGHT` (default 64) bounds simultaneous response streams per instance; `IMAGE_DOWNLOAD_STREAM_CHUNK_BYTES` (default 256 KiB) sets the chunk target. Storage ETags conditionally pin reads when supported. LocalFS opens under the resource lock after rechecking metadata, and the file handle remains tied to that file across atomic replacement. Backends without ETag do not hash the complete body just to produce a validator; ETag can be absent and Last-Modified is returned when available. Cache responses default to 60 seconds, public when `IMAGE_READ_AUTH=none` and private when reads require authentication. `IMAGE_CACHE_TTL_SECONDS=0` disables storage with `no-store`; `IMAGE_CACHE_CONTROL` overrides the full policy. `immutable` remains inappropriate for mutable slot URLs.

GET checks conditional validators from metadata before opening a response body, so a matching request can return `304 Not Modified` without transferring the object. Full and range responses use a consistent metadata/body snapshot: LocalFS reads coordinate with in-process writes, and S3-compatible backends use conditional `If-Match` reads when supported. If storage has no ETag, GET does not calculate a SHA-256 fallback because doing so would read the complete body and defeat streaming.

Example:

```dotenv
IMAGE_CACHE_TTL_SECONDS=60
```

Optional Tus 1.0 upload sessions are implemented behind `IMAGE_RESUMABLE_UPLOADS_ENABLED` (default `false`). Sessions use explicit `Upload-Length`, confirmed offsets, optional SHA-256 chunk checksums, a configurable expiry and per-PATCH byte cap. SQLite persists session status, offset, expiry, and chunk length/checksum manifest; chunk bytes live in durable OpenDAL staging objects. Startup recovery resets interrupted finalization and removes orphan staging objects. Finalization verifies and reconstructs the bounded source for the current image processor, then uses the existing synchronous validation/processing path. Existing multipart POST/PUT endpoints remain unchanged. GET streams full bodies or backend ranges with bounded chunks and configurable concurrent-download admission.

Future cache work may include:

- CDN-aware cache headers.
- **Versioned URLs for immutable caching (optional):** add a URL keyed by the SHA-256 digest of the final stored WebP and preserve the existing mutable slot URL for compatibility. Return the versioned URL additively from uploads so storefronts can store and use it. Apply a long lifetime such as `public, max-age=31536000, immutable` only to versioned URLs; keep a short TTL on the mutable URL. Before implementation, define retention and deletion for old versions, including storage lifecycle/cost and how resource deletion affects cached copies. Do not use an object-store ETag as the content hash unless the backend guarantees that meaning.
- A separate download egress/time budget or absolute stored-object ceiling for deployments that expose large media. Streaming bounds application-side buffering, but does not bound bytes sent or transfer duration; the current concurrent-stream limit is per instance.

---

### Additional Authentication Strategies

The service currently supports one bearer token with independent instance-wide `IMAGE_READ_AUTH` and `IMAGE_WRITE_AUTH` requirements. Both default to `required`. The existing processing profiles do not change authentication or authorization by namespace. Future work could add additional identity strategies and namespace-aware authorization.

Possible future strategies:

```text
JWT
reverse-proxy authentication
mTLS
application callback / policy service
```

Authorization could also become namespace-aware.

Remote-worker client certificates can currently be validated by a trusted TLS
proxy. That protects the worker control connection; File Infrastructure does
not terminate TLS or implement client-certificate authentication for its own
public API.

---

### Per-Namespace Policies Beyond Processing Profiles

Namespace-to-profile assignment is already implemented for WebP processing: input/output byte limits and target width/height may differ by namespace, with unspecified fields inheriting global values and then built-in defaults. This section concerns other policy types that are not currently configurable per namespace:

```text
products
users
articles
documents
```

Possible future namespace-specific configuration:

- Allowed source formats and output format.
- Slot limits (the current `IMAGE_MAX_SLOTS` value applies globally).
- Read/write authorization policy.
- Storage backend or object prefix.
- Storage quotas and retention rules.

---

### Configurable Slot Limits: Implemented Behavior

Implemented as the global `IMAGE_MAX_SLOTS` setting. It defaults to `5` and accepts `1..=255`. It limits creation: POST cannot create above the configured maximum; PUT may replace an existing higher slot but cannot create one. GET, HEAD, info, presign, list, and DELETE continue to work for existing slots above the setting. Resource listings report `max_creatable_slot`. Namespace-specific slot limits remain future work.

```dotenv
IMAGE_MAX_SLOTS=5
```

Reducing the configured limit does not hide or delete existing higher-numbered slots. They remain accessible and can be deleted or replaced with PUT; new slots above the limit are rejected.

---

### Observability

The current optional `/metrics` endpoint (`IMAGE_METRICS_ENABLED=true`) exports three bounded-cardinality Prometheus metric families:

- `file_infrastructure_http_requests_total`, a counter labeled by HTTP method and status class (not route, namespace, or resource).
- `file_infrastructure_http_request_duration_seconds`, an HTTP request-duration histogram with sum and count.
- `file_infrastructure_rate_limited_requests_total`, a counter of requests rejected with `429`.

The endpoint's authentication is independent of image read/write policies: `IMAGE_METRICS_AUTH` defaults to `true`, and an API key is required at startup when metrics are enabled with authentication. JSON `tracing` logs separately include request ID, method, normalized route label, status, and duration. This is HTTP-level instrumentation only: the service does not currently export OpenTelemetry traces/metrics or measure image processing/compression and storage operations.

Future observability work may add:

- Processing-duration metrics.
- Input/output byte and compression-ratio metrics.
- Resize/encoding attempts and processing failures.
- Storage operation duration, failures, and backend labels.
- OpenTelemetry exporters and distributed tracing.

Future metrics should avoid namespace/resource labels by default, to prevent high-cardinality series and avoid exposing customer identifiers.

---

### Distributed Rate Limiting and Quotas

The current per-process rate limiter does not share counters across replicas and uses the socket peer address. It does not resolve end-user IPs behind proxies, and clients sharing a CGNAT/proxy/CDN address share one budget. Future work may add an explicit trusted-proxy allowlist and safe client-IP extraction (never trusting arbitrary forwarded headers), distributed limits, and additional quotas for:

- Uploads per namespace.
- Storage used per namespace.
- Processing CPU budget.
- Daily upload quotas.

---

### Remote Worker Execution: Implemented Behavior and Remaining Work

Core can execute image processing locally or dispatch synchronous
`/api/images/...` requests and durable `/api/image-jobs/...` work to separately
deployed `image-worker` processes.
Workers register their image capability, long-poll Core, fetch staged input,
process it, and write output to the shared backend's per-attempt staging key.
Core validates assignment metadata, then creates separate durable copy and
verify/delete jobs in its publication queue. This is opt-in with the `workers`
build feature and `IMAGE_WORKERS_ENABLED=true`. Builds that include
`image-inprocess` can fall back to the local processor when no compatible worker
is registered; a worker-only Core build has no local processor and requires an
available worker. Synchronous `/api/images/...` requests wait for the selected
processor to finish before returning their normal response.

SQLite/WAL remains local to one Core instance. Worker assignment state is
in-memory, but the accepted job, staged source, attempt count, and final result
stay durable in Core; a timeout, worker loss, or Core restart lets the job be
retried from staging. Processing is at least once, so the Core's target fence
and conditional publication prevent stale attempts from replacing newer data.
Local worker control uses HTTP over a Unix-domain socket, protected by the
socket's owner-only filesystem permissions and a shared bearer token. Remote
workers require HTTPS and verify the server certificate; an optional client
certificate can authenticate them to a trusted TLS proxy. The Core listener is
plain HTTP and must be reachable only from that proxy, while the separate
bearer token remains required. Worker heartbeats, capped reconnect backoff,
and re-registration after Core restarts support transient failures. TLS
termination in Core, per-job storage credentials, cross-Core coordination,
shared workers serving multiple Core instances, and workers for video,
document, and other processors remain future work. The proxy-validated client
certificate does not make Core a native TLS server or replace the worker bearer
token.

---

### Direct-to-Object-Storage Uploads

Because S3-compatible storage is already supported, a future architecture could allow clients to upload source files directly to object storage through presigned URLs.

Conceptually:

```text
Client
  |
  +----> File Infrastructure: request upload authorization
  |
  <----+ Presigned URL
  |
  +----> Object storage directly
```

A worker or callback could then process the source image.

This would avoid routing large source uploads through the application server.

The current implementation does not provide presigned upload flows.

---

### Database Integration

File Infrastructure currently requires embedded SQLite/WAL for durable job
state. The storage inventory/catalog is optional and uses a separate SQLite
database. The service does not require an external database server or a
customer-owned relational database. A future external/shared database
integration could support cross-Core coordination or customer-owned metadata
such as:

- Durable per-image metadata beyond the on-demand information endpoint and
  current inventory fields.
- Ownership.
- Customer-owned audit trails.
- Logical deletion.
- Cross-Core processing state; current job state is local to one Core in
  SQLite/WAL.
- Deduplication.
- Reference counting.
- Expiration policies.

Image binaries should normally continue to live in object storage or filesystem
storage rather than a relational database unless a deployment has a specific
reason to do otherwise.

---

### Deduplication

Possible future support:

```text
SHA-256(source bytes)
```

or a hash of normalized image contents.

This could prevent storing the same image repeatedly.

---

### Content Addressing

An alternative storage strategy could use hashes:

```text
ab/cd/abcdef....webp
```

instead of resource-based object keys.

The application layer could then map resource slots to content hashes.

This would be a different logical storage strategy while still remaining compatible with the OpenDAL storage abstraction.

---

### Storage Migration

Because multiple storage backends now exist, migration tooling is a realistic future feature.

Possible migrations include:

```text
filesystem -> S3
S3 -> filesystem
MinIO -> S3
S3 -> R2
bucket A -> bucket B
```

A migration tool should preserve logical object keys so application-facing image URLs do not need to change.

Possible commands could eventually include:

```bash
file-infrastructure migrate-storage
file-infrastructure verify-storage
```

---

### Configuration File Support

Environment variables are convenient for deployments, but future versions may support a structured configuration file:

```text
file-infrastructure.toml
```

Example direction:

```toml
[server]
bind = "0.0.0.0:3000"

[storage]
scheme = "s3"

[storage.options]
bucket = "images"
region = "us-east-1"

[processing]
format = "webp"
max_source_mb = 15
max_output_kb = 400
max_concurrency = 4

[auth]
mode = "bearer"
```

Environment variables could override configuration-file values.

A possible precedence model:

```text
defaults
   <
configuration file
   <
environment variables
   <
command-line arguments
```

---

### Command-Line Configuration

A future CLI may provide:

```bash
file-infrastructure \
  --bind 0.0.0.0:3000 \
  --config ./file-infrastructure.toml
```

Other commands could include:

```bash
file-infrastructure serve
file-infrastructure validate-config
file-infrastructure migrate-storage
file-infrastructure verify-storage
file-infrastructure inspect
```

---

### Complete Configuration Goal

The long-term objective is that deployment-specific behavior can be changed without modifying or recompiling application code.

Eventually, configuration should be able to control:

```text
Server
├── bind address
├── public URL
├── proxy awareness
└── request limits

Storage
├── scheme
├── path / bucket
├── region
├── endpoint
├── prefix
├── credentials strategy
├── migration behavior
└── per-namespace policy

Processing
├── source limits
├── decoder limits
├── output format
├── output size
├── dimensions
├── resize strategy
├── quality levels
├── concurrency
└── profiles

HTTP
├── cache headers
├── CORS
├── compression policy
└── security headers

Authentication
├── mode
├── keys
├── JWT settings
└── namespace policies

Observability
├── logging format
├── log level
├── metrics
└── tracing
```

The goal is to keep the core pipeline stable:

```text
HTTP
  |
  v
Application Service
  |
  +----> Processing
  |
  +----> Storage
               |
               v
            OpenDAL
```

while making deployment-specific behavior configurable.

---

## Possible Future Workspace Expansion

The first workspace boundary and the image-worker runtime are implemented.
New processor families can be added as separate members when implemented:

```text
crates/
├── file-core/                  # implemented
├── processor-contract/         # implemented
├── processor-image/            # implemented
├── worker-protocol/            # versioned DTOs and worker contracts
├── worker-runtime/             # image-worker executable and Core polling
├── processor-video/            # future, when required
└── processor-document/         # future, when required
```

If storage construction becomes sufficiently complex, a dedicated infrastructure crate or module could be introduced:

```text
crates/file-core/src/
├── storage.rs
```

or:

```text
crates/file-core/src/
├── storage/
│   └── mod.rs
```

That module could construct and configure OpenDAL operators while `images/store.rs` remains concerned only with image object keys and image storage operations.

Provider-specific modules should not be introduced unless they are actually necessary.

---

## Architectural Direction

The current architecture already provides the storage boundary that the original roadmap anticipated.

Future work should preserve this separation:

```text
HTTP
  |
  v
Application Service
  |
  +----> Processing
  |
  +----> ImageStore
             |
             v
          OpenDAL
```

Handlers should remain unaware of storage providers.

Image processing should remain independent of storage.

`ImageStore` should remain concerned with logical image storage rather than provider-specific infrastructure details.

OpenDAL should absorb backend differences wherever possible.

This allows storage capabilities to evolve without collapsing HTTP, processing, and infrastructure concerns into the same modules.

---
