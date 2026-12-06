[← Back to README](../README.md)

# Configuration

File Infrastructure combines runtime environment configuration with safety limits that have configurable defaults. Upload byte limits, output dimensions, decoder dimensions, decoder allocation, and processing-memory admission can be configured through environment variables. These settings have a direct hardware cost: the compressed file size does not predict the decoded pixel buffer or temporary resize/encode buffers, and concurrent processing multiplies that working memory. The service does not detect available host RAM and choose values automatically; the operator should size these settings for the machine and container limits.

Storage is provided through OpenDAL. The currently compiled storage backends are:

- Local filesystem.
- S3.
- S3-compatible object storage such as MinIO and Cloudflare R2.

---

## Resource Organization

Images are grouped using three values:

```text
namespace
resource_id
slot
```

For example:

```text
products / 845 / 1
products / 845 / 2
users    / 42  / 1
articles / abc / 1
```

These values are converted into a backend-independent storage object key.

For example:

```text
products/845/01.webp
products/845/02.webp
users/42/01.webp
articles/abc/01.webp
```

The same logical object key is used regardless of whether the configured backend is a local filesystem or S3-compatible object storage.

With local filesystem storage, the resulting layout looks like:

```text
<root>/
├── products/
│   └── 845/
│       ├── 01.webp
│       └── 02.webp
│
├── users/
│   └── 42/
│       └── 01.webp
│
└── articles/
    └── abc/
        └── 01.webp
```

Slot numbers are one-based values from `1` through `255`. `IMAGE_MAX_SLOTS` defaults to `5` and limits the highest slot number that may be created; it does not hide existing higher-numbered slots.

`POST` creates an image only in an empty slot and within the configured limit. `PUT` creates within the limit or replaces an existing image, including one above the limit.

---

## Validation Rules

### Namespace

A namespace:

- Must not be empty.
- Must not exceed 32 characters.
- May contain lowercase ASCII letters.
- May contain numbers.
- May contain `-`.
- May contain `_`.

Examples:

```text
products
product-images
product_images
catalog2026
```

Uppercase names are deliberately rejected so values such as:

```text
product
Product
PRODUCT
```

cannot become separate storage namespaces.

### Resource ID

A resource ID:

- Must not be empty.
- Must not exceed 100 characters.
- May contain ASCII letters.
- May contain numbers.
- May contain `-`.
- May contain `_`.

Examples:

```text
845
product-845
01JABCXYZ
external_id_42
```

Path separators and arbitrary storage-key characters are not accepted.

This prevents route values from changing the intended storage hierarchy.

### Slot

Slot numbers are one-based `u8` values (`1..=255`). `IMAGE_MAX_SLOTS` defaults to `5` and sets the highest slot number allowed when creating a new image. It is global, not namespace-specific.

The setting does not hide or block access to existing slots above the configured value. GET, HEAD, image info, presigned reads, resource listings, and DELETE continue to work for those images. PUT may replace an existing high-numbered slot, but returns `400 Bad Request` if that slot does not exist and would have to be created. POST above the configured maximum returns `400 Bad Request`.

For example, allowing new images in slots 1 through 12:

```text
IMAGE_MAX_SLOTS=12
```

Slots use two-digit formatting in storage object keys:

```text
1 -> 01.webp
2 -> 02.webp
5 -> 05.webp
12 -> 12.webp
```

---

## Image Processing Strategy

The service enforces maximum WebP width/height bounds and a maximum encoded byte size. Defaults are:

```text
1024 × 1024 px maximum; 100 KiB
```

`IMAGE_OUTPUT_WIDTH` and `IMAGE_OUTPUT_HEIGHT` are independent maximum bounds, not an exact canvas. Images that fit both bounds keep their dimensions and are never enlarged or cropped; for example, a 1024×576 image is valid under the default 1024×1024 bounds. If either bound is exceeded, the service center-crops to the configured aspect ratio and resizes down only if needed to fit both bounds. The same decoded source pixels are encoded repeatedly at different lossy WebP qualities; a binary search selects the highest quality that fits the byte limit. If quality 0 still exceeds the limit, the service reduces dimensions in further steps while preserving the cropped source aspect ratio and resampling from the decoded pixels.

WebP quality can be reduced all the way to `0`. The service reduces dimensions only when needed to fit the byte limit, and returns `422` only if the configured limit is too small even for a 1×1 WebP image.

The default processing settings and current decoder safety limits are:

```text
Maximum source image:         15 MiB
Maximum output image:        100 KiB
Maximum output dimensions:   1024 × 1024 px
Maximum decoder dimension:   12,000 px
Maximum decoder allocation:  256 MiB
Processing memory budget:   1,056 MiB
```

Input/output byte limits, maximum output dimensions, decoder dimensions/allocation, memory budgets, and concurrency are runtime-configurable. There are no project-defined operational ceilings such as a 1 GiB file cap or 256 GiB memory cap: the service accepts values representable by the relevant platform types and Tokio semaphore, subject to checked memory-estimate arithmetic and the configured admission budgets. This allows deployments with large machines to choose larger limits. It does not detect available host or container memory. Set operating limits to match the deployment and raise the processing budget only when the host has adequate resources. The processing budget is enforced separately from `IMAGE_MAX_CONCURRENCY`: the smaller of CPU concurrency and the number of operations admitted by the memory budget determines effective processing concurrency. `IMAGE_MAX_OUTPUT_BYTES` limits the encoded WebP object, not the temporary RAM needed to decode, resize, and encode it. Values above the defaults can require substantially more RAM and CPU even when the final WebP is small. The memory budget uses a conservative estimate, not real-time RSS measurement; leave additional container/host headroom for the allocator, HTTP, storage, and other application memory. Values that overflow the service's memory calculations or exceed Tokio's semaphore capacity reject startup.

### Per-namespace processing profiles

Processing profiles are optional. If neither profile variable is configured, processing remains exactly on the existing global policy. Profiles currently support WebP output and can override the input byte limit, output byte limit, and maximum output dimensions for selected namespaces. Every omitted profile field inherits its matching global setting (`IMAGE_MAX_INPUT_BYTES`, `IMAGE_MAX_OUTPUT_BYTES`, `IMAGE_OUTPUT_WIDTH`, or `IMAGE_OUTPUT_HEIGHT`). Each global setting in turn uses its built-in default when unset. Slot maximum and processing concurrency remain global.

Configure profile definitions and namespace assignments as JSON objects:

```dotenv
IMAGE_PROCESSING_PROFILES='{"product":{"max_input_bytes":18874368,"max_output_bytes":409600,"output_width":2000,"output_height":2000},"avatar":{"max_output_bytes":102400,"output_width":512,"output_height":512}}'
IMAGE_NAMESPACE_PROFILES='{"products":"product","users":"avatar"}'
```

The first object maps profile names to partial processing policies. The second maps a validated namespace to a profile name. For any field the precedence is: profile value, then the matching global environment setting, then the built-in default. For example, an unset input limit defaults to 15 MiB; setting `IMAGE_MAX_INPUT_BYTES=17825792` makes the global value 17 MiB; a profile with `max_input_bytes: 18874368` raises only its assigned namespaces to 18 MiB. A profile without `max_input_bytes` inherits the global value. The HTTP body limit accounts for the largest input limit assigned to any namespace plus multipart overhead; the selected namespace's source-image limit is checked separately. Namespaces without an assignment keep the global policy and report `"profile": "default"` in image information. Profile names use lowercase letters, digits, `-`, and `_`; `default` is reserved. Profile width and height must be set together and each must be within the configured decode dimension limit; input and output byte limits must be positive and fit the platform's `usize`. Invalid JSON, unknown profile fields, invalid identifiers, or references to undefined profiles reject startup. Changing a profile affects future uploads; stored images are not automatically reprocessed.

Profiles are namespace-specific processing rules only. They do not set authentication, allowed input formats, output format, maximum slots, storage backend/prefix, quota, or retention. Those settings currently remain instance-wide (where implemented); per-namespace variants for them are future work.

---

## Concurrency Model

Image decoding, resizing, and WebP encoding are CPU-intensive operations.

Running these directly inside an asynchronous task could block Tokio worker threads and degrade the HTTP service.

The service therefore uses:

```rust
tokio::task::spawn_blocking(...)
```

for CPU-heavy image work.

A semaphore limits how many image-processing jobs may execute simultaneously:

```dotenv
IMAGE_MAX_CONCURRENCY=2
IMAGE_MAX_UPLOADS_IN_FLIGHT=4
# IMAGE_UPLOAD_MEMORY_BUDGET_BYTES=62914560
IMAGE_UPLOAD_MEMORY_THRESHOLD_BYTES=8388608
IMAGE_UPLOAD_READ_TIMEOUT_SECONDS=120
IMAGE_SHUTDOWN_TIMEOUT_SECONDS=25
IMAGE_MAX_INPUT_BYTES=15728640
IMAGE_MAX_OUTPUT_BYTES=102400
IMAGE_OUTPUT_WIDTH=1024
IMAGE_OUTPUT_HEIGHT=1024
IMAGE_MAX_SLOTS=5
```

This is particularly important when processing large source images because several concurrent decodes may consume significant CPU and memory.

Storage operations are handled asynchronously through OpenDAL and are independent of the image-processing semaphore.

## Authentication

Reads and writes are protected by default. The service fails at startup unless `IMAGE_API_KEY` is configured whenever either policy is `required`.

```http
Authorization: Bearer <IMAGE_API_KEY>
```

Use `IMAGE_READ_AUTH=none` for public GET, HEAD, resource listing, image information, and presign requests. Use `IMAGE_WRITE_AUTH=none` to allow POST, PUT, and DELETE without a key. Setting both to `none` disables API authentication and should be limited to controlled environments. The policies are independent; a required policy always requires `IMAGE_API_KEY`.

`GETMETHOD_AUTH` is no longer supported. If it is present, startup fails and directs you to the separate read/write settings. Existing deployments must migrate their configuration explicitly.

## Rate limits and observability

Read and write requests use independent fixed-window limits per socket peer IP. Defaults are 600 reads and 60 writes per 60 seconds. A limit of `0` disables that request class. Excess requests return `429 Too Many Requests` and `Retry-After`. Limits are local to one process; replicas do not share counters. The bearer key does not define the rate-limit identity: requests from the same source IP share each budget whether they include a key or not. Health routes bypass rate limiting.

This is a source-network limit, not a per-person or per-ERP-user quota. Users behind carrier-grade NAT (CGNAT), an office gateway, a reverse proxy, or a CDN can appear as one IP and collectively consume the same budget. This can cause legitimate clients to receive `429` during traffic peaks. When deploying behind an intermediary, the service still sees the intermediary's socket IP; it does not trust `X-Forwarded-For` or `Forwarded`. Do not set a low per-IP limit for shared public traffic without accounting for that aggregation. Raise the applicable limit for the expected aggregate traffic, or enforce fairness at a trusted edge. Setting a limit to `0` removes that application-level protection for that request class.

Every response includes a server-generated `X-Request-ID`. Structured JSON logs use `tracing`; set `RUST_LOG` to adjust the filter (for example, `RUST_LOG=file_core=debug`). Set `IMAGE_METRICS_ENABLED=true` to expose Prometheus metrics at `/metrics`. Authentication is independently controlled by `IMAGE_METRICS_AUTH`, which defaults to `true`.

The current endpoint exports HTTP request totals by method/status class, an HTTP request-duration histogram, and a counter for rate-limited (`429`) requests. It does not currently report image-processing duration, compression ratio, input/output bytes, storage latency/failures, or OpenTelemetry traces/metrics. Those are future observability features, not part of the current endpoint.

## Cache and Presigned Read URLs

Image GET and HEAD responses use a 60-second cache lifetime by default. Public reads (`IMAGE_READ_AUTH=none`) get `Cache-Control: public, max-age=60`; private reads use `private, max-age=60` so shared caches cannot expose authenticated images. Set `IMAGE_CACHE_TTL_SECONDS` to change the lifetime; `0` emits `Cache-Control: no-store`. `IMAGE_CACHE_CONTROL` overrides the complete header, so do not set it to `public` for protected images unless a shared-cache design explicitly accounts for authorization. A fresh cached response may remain visible for the configured TTL after a PUT. ETag and Last-Modified let a cache validate after the response becomes stale; they do not invalidate a still-fresh response. Avoid `immutable` while a slot can be overwritten at the same URL.

Image GET responses stream from an OpenDAL reader through bounded chunks; the handler does not collect the complete object in a `Vec`. A supported `Range` request is decided from metadata before opening the body and asks the backend for only that byte interval. `IMAGE_MAX_DOWNLOADS_IN_FLIGHT` limits active response streams per process (default `64`; valid values are positive integers no greater than Tokio's `Semaphore::MAX_PERMITS`); saturation returns `503 Service Unavailable` with `Retry-After: 1`. The upper bound is a technical semaphore limit, not a recommended operating value: choose a limit that fits the host's memory, storage, and network capacity. `IMAGE_DOWNLOAD_STREAM_CHUNK_BYTES` sets the reader chunk target (default `262144`, 256 KiB; valid range `1..=16777216`). These limits bound application-side read buffering and concurrent streams, not total egress or transfer duration. Once response headers have been sent, a storage/network stream failure terminates the body instead of becoming a normal JSON error.

When the storage backend supplies an ETag, the reader is opened conditionally against the metadata version. LocalFS instead opens the file under the resource lock after confirming metadata; the open file handle remains tied to that file if a later atomic replacement occurs. Backends without an ETag do not trigger a full-body hash just to construct a GET validator, because that would defeat streaming. ETag is therefore optional; Last-Modified is returned when available.

For a storefront or other public image catalog, the 60-second public default lets shared caches and CDNs reuse popular images during traffic spikes. A replacement at the same URL can remain stale for up to that minute. For private ERP images, the default is `private` and only user-agent caches may reuse them; use `no-store` for sensitive content. A versioned URL avoids that freshness tradeoff by changing the URL whenever the image is replaced, so each URL continues to identify the same bytes.

`IMAGE_PRESIGN_TTL_SECONDS` controls the validity period of presigned read URLs. It defaults to `3600` seconds and accepts values from `1` through `604800` seconds. Presigning only works when the configured OpenDAL backend supports `presign_read`; filesystem storage returns `501 Not Implemented`.

---

## Runtime Configuration

Copy `.env.example` to `.env` if desired:

```bash
cp .env.example .env
```

A minimal local configuration is:

```dotenv
IMAGE_BIND=127.0.0.1:3000

IMAGE_STORAGE_SCHEME=fs

IMAGE_MAX_CONCURRENCY=2

# IMAGE_API_KEY=change-me

# IMAGE_PUBLIC_BASE_URL=https://images.example.com
```

### `IMAGE_BIND`

Address on which the service listens.

Default:

```text
127.0.0.1:3000
```

Example:

```dotenv
IMAGE_BIND=0.0.0.0:3000
```

---

## Storage Configuration

Storage configuration uses two concepts:

```text
IMAGE_STORAGE_SCHEME
IMAGE_STORAGE_*
```

`IMAGE_STORAGE_SCHEME` selects the OpenDAL backend.

All other environment variables beginning with:

```text
IMAGE_STORAGE_
```

are converted into backend-specific OpenDAL configuration options.

For example:

```text
IMAGE_STORAGE_BUCKET
```

becomes:

```text
bucket
```

and:

```text
IMAGE_STORAGE_ACCESS_KEY_ID
```

becomes:

```text
access_key_id
```

Empty storage configuration values are ignored.

### `IMAGE_STORAGE_SCHEME`

Selects the OpenDAL storage backend.

Default:

```dotenv
IMAGE_STORAGE_SCHEME=fs
```

Currently compiled schemes:

```text
fs
s3
```

S3-compatible services also use:

```dotenv
IMAGE_STORAGE_SCHEME=s3
```

with a custom endpoint when required.

`IMAGE_STORAGE_ROOT` maps to OpenDAL's backend root option for both filesystem
and S3 storage. For S3, it acts as an object-key prefix inside the configured
bucket; for filesystem storage, it is the local root directory. Core and any
image workers that share storage must use compatible scheme, bucket/endpoint,
and root settings so they address the same objects.

---

## Filesystem Storage

Basic configuration:

```dotenv
IMAGE_STORAGE_SCHEME=fs
```

If no root is explicitly configured, File Infrastructure uses the operating system's local application-data directory.

Typical defaults are:

Linux:

```text
~/.local/share/image-service/images
```

Windows:

```text
%LOCALAPPDATA%\image-service\images
```

macOS:

```text
~/Library/Application Support/image-service/images
```

The `image-service` directory name is retained for existing installations so
upgrading the executable does not silently move or abandon stored files and
SQLite state. It is a data-directory compatibility default, not the name of
the application package or executable.

Each data location can be set explicitly. To keep an existing installation's
layout during an upgrade, point these settings at its current paths:

```dotenv
IMAGE_STORAGE_ROOT=/var/lib/image-service/images
IMAGE_STORAGE_ATOMIC_WRITE_DIR=/var/lib/image-service/images/.tmp
IMAGE_JOB_DB_PATH=/var/lib/image-service/jobs.sqlite3
IMAGE_STORAGE_CATALOG_DB_PATH=/var/lib/image-service/storage-catalog.sqlite3
```

`IMAGE_STORAGE_ROOT` is also used by the separate `image-worker`; configure the
same value for Core and worker when they share LocalFS staging. SQLite path
variables are used by Core.

### `IMAGE_STORAGE_ROOT`

Optional filesystem storage root.

Example:

```dotenv
IMAGE_STORAGE_ROOT=/var/lib/image-service/images
```

The service process must have permission to create directories and write files below this location.

With:

```dotenv
IMAGE_STORAGE_ROOT=/var/lib/image-service/images
```

an image such as:

```text
products/845/01.webp
```

is physically stored as:

```text
/var/lib/image-service/images/products/845/01.webp
```

### `IMAGE_STORAGE_ATOMIC_WRITE_DIR`

Optional temporary directory used by OpenDAL for atomic filesystem writes.

When filesystem storage is selected and this option is omitted, File Infrastructure automatically uses:

```text
<IMAGE_STORAGE_ROOT>/.tmp
```

For example:

```text
/var/lib/image-service/images/.tmp
```

It can be overridden explicitly:

```dotenv
IMAGE_STORAGE_ATOMIC_WRITE_DIR=/var/lib/image-service/tmp
```

Atomic filesystem writes ensure that readers observe a complete previous image or a complete replacement image rather than a partially written destination file.

This option applies to filesystem storage and should not normally be configured for S3.

---

## S3 Storage

S3 storage uses the same `ImageStore` and logical object keys as filesystem storage.

Example:

```dotenv
IMAGE_STORAGE_SCHEME=s3

IMAGE_STORAGE_BUCKET=my-images
IMAGE_STORAGE_REGION=us-east-1

IMAGE_STORAGE_ACCESS_KEY_ID=...
IMAGE_STORAGE_SECRET_ACCESS_KEY=...
```

An image still uses the logical key:

```text
products/845/01.webp
```

but is stored as an object inside the configured bucket rather than as a local file.

Common options include:

```text
IMAGE_STORAGE_BUCKET
IMAGE_STORAGE_REGION
IMAGE_STORAGE_ENDPOINT
IMAGE_STORAGE_ACCESS_KEY_ID
IMAGE_STORAGE_SECRET_ACCESS_KEY
```

The exact available options depend on the OpenDAL S3 backend.

Storage credentials are secrets and must never be committed to the repository.

---

## S3-Compatible Storage

S3-compatible services use the `s3` scheme with an appropriate endpoint.

Generic example:

```dotenv
IMAGE_STORAGE_SCHEME=s3

IMAGE_STORAGE_BUCKET=my-images
IMAGE_STORAGE_REGION=us-east-1
IMAGE_STORAGE_ENDPOINT=https://s3-compatible.example.com

IMAGE_STORAGE_ACCESS_KEY_ID=...
IMAGE_STORAGE_SECRET_ACCESS_KEY=...
```

This approach can be used with services such as:

- MinIO.
- Cloudflare R2.
- Other S3-compatible object stores.

Provider-specific values such as region, endpoint, and credential configuration depend on the selected service.

---

## Other Runtime Options

### `IMAGE_MAX_CONCURRENCY`

Maximum number of CPU-heavy image-processing operations that may execute concurrently.

Default:

```text
2
```

Example:

```dotenv
IMAGE_MAX_CONCURRENCY=4
```

Must be a positive integer no greater than Tokio's semaphore permit maximum. Invalid values reject startup rather than silently falling back to the default.

### Upload admission and body budget

`IMAGE_MAX_UPLOADS_IN_FLIGHT` limits concurrent upload admission. Default: `4`; valid values are positive and no greater than Tokio's semaphore permit maximum. `IMAGE_UPLOAD_MEMORY_THRESHOLD_BYTES` sets the per-request in-memory threshold for synchronous `POST`/`PUT` uploads. Default: `8388608` (8 MiB); it must be a positive integer representable as `usize`. Once observed input bytes cross this threshold, the receiver writes the buffered prefix and remaining chunks to a private `__image_transfer/` staging object. This threshold only selects RAM versus staging; the selected global/profile `IMAGE_MAX_INPUT_BYTES` remains the absolute limit and is enforced against actual bytes regardless of `Content-Length`. Async image-job uploads continue to stream directly to their separate `__image_jobs/` prefix.

Synchronous uploads reserve the smaller of their effective input limit and the memory threshold while receiving. Before a staged source is loaded for image decoding, the service extends that reservation to cover the complete observed source size; if the extra budget is unavailable, it returns `503 Service Unavailable` (service temporarily unavailable) with `Retry-After: 1` and removes the staged source. The reservation stays held through processing. `IMAGE_UPLOAD_MEMORY_BUDGET_BYTES` defaults to four times the largest effective input limit across the global policy and assigned namespace profiles, rounded to 1 MiB units; with the default 15 MiB input limit, that is 60 MiB. It must cover the largest configured input and fit the platform's `usize` and Tokio semaphore limits. The budget must still cover the largest configured input because processing requires the complete source in memory. Reservations are rounded up to 1 MiB per upload and the available budget is rounded down. Async image-job uploads reserve a fixed 5 MiB writer-buffer allowance. When upload admission is exhausted, the request receives `503 Service Unavailable` with `Retry-After: 1` and may be retried.

`IMAGE_UPLOAD_READ_TIMEOUT_SECONDS` limits the entire multipart read. Default: `120`; valid range `1..=86400`. A timeout returns `408 Request Timeout` (request timed out). Partial synchronous staging is scheduled for deletion when a request fails, times out, or is cancelled. Upload admission remains reserved while the source is being processed, even if the client disconnects after CPU work starts; the existing `IMAGE_MAX_CONCURRENCY` continues to limit the encoder separately. The body budget covers compressed source bytes, not decoder buffers, WebP output, an individual HTTP body frame, HTTP/proxy buffers or allocator overhead. Staging bounds the service's retained receive buffer; it does not make image decoding itself streaming. Set container memory limits with those additional costs in mind.

`IMAGE_RESUMABLE_UPLOADS_ENABLED` enables the optional Tus 1.0 API at `/api/image-uploads`. Default: `false`, preserving the current API surface. `IMAGE_RESUMABLE_UPLOAD_TTL_SECONDS` controls the lifetime of sessions; default `86400` seconds (24 hours), valid range `60..=2678400`. `IMAGE_RESUMABLE_UPLOAD_MAX_CHUNK_BYTES` bounds each PATCH body; default `8388608` (8 MiB), valid range is positive `usize`. A session requires a known `Upload-Length`, checked against the effective namespace input limit at creation. SQLite stores session status, declared length, confirmed offset, expiry, and chunk checksum/length manifest. Confirmed chunk bytes are separate durable OpenDAL staging objects under the reserved `__image_transfer/resumable/` prefix. Persist both the SQLite database and the configured storage backend to retain sessions across restarts. See the [API guide](api.md#resumable-uploads-tus-10) for the request contract.

`IMAGE_SHUTDOWN_TIMEOUT_SECONDS` sets the maximum HTTP drain period after SIGINT or SIGTERM. Default: `25`; valid range `1..=3600`. The service stops accepting new connections and waits for active requests until they finish or the deadline expires, then drains the background dispatcher for up to the same timeout. Set the container/orchestrator stop grace period longer than both periods; for example, use `stop_grace_period: 60s` with the default. A job that exceeds the deadline keeps its lease in SQLite; after the lease expires, it can be retried. Tokio blocking image tasks cannot be forcibly cancelled once running; the process exit terminates any remaining work.

### Durable internal job scheduler

The service initializes a SQLite/WAL database for durable jobs. The database
is required and is not controlled by an enable/disable setting. The explicit
`/api/image-jobs/...` API stages an upload and queues image processing; normal
`/api/images/...` operations remain synchronous. If Core is built with the
`workers` feature and `IMAGE_WORKERS_ENABLED=true`, it can wait for a separate
worker to process these requests before returning the response. With
`image-inprocess` also compiled, Core can fall back to local processing when no
worker is available; a worker-only build requires an available worker.
Storage inventory, mutation
recovery, image verification, maintenance, and read-only policy audit handlers
are registered when `IMAGE_STORAGE_USAGE_ENABLED=true`.

`IMAGE_JOB_DB_PATH` selects the SQLite file. When unset, it uses the platform's
local application data directory under `image-service/jobs.sqlite3`. The
service creates parent directories. Keep the file, `-wal`, and `-shm` files on
the same persistent local volume. The Docker image sets the path to
`/var/lib/image-service/jobs.sqlite3` and declares `/var/lib/image-service` as
a volume. A temporary filesystem for this directory loses queued jobs when
the container stops.

`IMAGE_BACKGROUND_JOB_CONCURRENCY` limits the number of internal jobs claimed
at once. Default: `1`; it must be positive and no greater than Tokio's semaphore
permit maximum. Choose a value that fits CPU, memory, storage, and database
capacity.

`IMAGE_ASYNC_MAX_JOBS` bounds active staged-image jobs. Default: `1000`; it must
be a positive value representable by the platform and SQLite's signed job
count. This is a configurable queue-capacity control, not a processing
concurrency setting. `IMAGE_ASYNC_MAX_STAGED_BYTES` bounds the total source
bytes held by active image-processing jobs. Default: `1073741824` (1 GiB);
valid range `1..=18446744073709551615`. Admission is recorded transactionally
with the job after staging. A full queue returns `503 Service Unavailable`
with `Retry-After: 1`; the just-staged object is removed. Keep the backend's
service-reserved `__image_jobs/` prefix and `IMAGE_JOB_DB_PATH` on durable storage if
accepted work must survive a restart. The prefix is reserved by the service; it
does not create separate filesystem or bucket ACLs, so restrict direct access
to the configured storage backend with its normal permission controls.

`IMAGE_BACKGROUND_IDLE_SECONDS` is the quiet period with no active API request
before the dispatcher can claim system catalog and policy work. Default: `30`;
valid range `0..=86400`. Setting `0` removes the delay, but system jobs still
wait until there are no active API requests. A unit already running is not
preempted if a request arrives. The user-facing `image.processing` queue
bypasses this idle gate so accepted image jobs can run during traffic; it
remains bounded by the shared scheduler concurrency, upload-memory admission,
and image-processing semaphore.

`IMAGE_BACKGROUND_WINDOW_UTC` optionally restricts background work to a daily
UTC window in `HH:MM-HH:MM` format, for example `22:00-06:00`. System catalog
and policy jobs require both this window (when set) and the idle period. The
user-facing `image.processing` queue bypasses the idle gate so accepted uploads
can complete during traffic, but still obeys the UTC window. Omit the setting
to allow jobs whenever their other dispatch conditions are met. Convert a
customer's local maintenance window to UTC when configuring this value.

`IMAGE_JOB_RETENTION_DAYS` controls how long terminal job records and their
event history remain in SQLite. Default: `30`; valid range `1..=3650`. Jobs
still referenced as dependencies by another job are retained until that
dependency chain is no longer needed.

The scheduler gives foreground HTTP activity priority between work units. Its
current concurrency limit bounds in-flight background handlers; a running
handler must checkpoint and keep each unit reasonably small. Finer CPU/IO
quotas and per-queue policies can be added as job types are introduced. SQLite is intended
for one Core instance on persistent local storage; do not put its WAL files on
NFS/SMB or share one SQLite file between Core replicas. Optional remote workers
use the same Core-owned durable job identity and lease; clients do not choose
local versus remote execution. Core and worker must share the configured image
storage backend so workers can write per-attempt results under the reserved
`__image_worker_results/` prefix. Core publishes with a backend copy, then a
dependent job verifies object lengths and deletes the temporary result. See
[Background Jobs](jobs.md#remote-image-worker-dispatch) for Core and worker
environment variables and recovery behavior.

For a worker on another host, `IMAGE_WORKER_CORE_URL` must use HTTPS; plain HTTP
is accepted only for loopback development. The worker verifies the server
certificate and hostname. `IMAGE_WORKER_TLS_CA_CERT_PATH` adds a private CA;
`IMAGE_WORKER_TLS_CLIENT_CERT_PATH` and `IMAGE_WORKER_TLS_CLIENT_KEY_PATH`
configure an optional PEM client identity for mutual TLS at a trusted proxy.
Protect the private key as a deployment secret. Core still requires
`IMAGE_WORKER_AUTH_TOKEN`, and its HTTP listener must be reachable only from
the TLS proxy. `IMAGE_WORKER_HEARTBEAT_INTERVAL_SECONDS` defaults to `10`
seconds (`1..=60`); keep it below the Core assignment timeout. The worker uses
capped backoff and re-registers after Core restarts.

### Storage usage catalog

Storage usage reporting is opt-in to preserve existing deployments. Set
`IMAGE_STORAGE_USAGE_ENABLED=true` to initialize a separate persistent SQLite
catalog, register the inventory, mutation-recovery, verification, maintenance,
and audit jobs, and expose `GET /api/storage/usage`, `GET /api/storage/views`,
`POST /api/storage/reconcile`, and the policy audit endpoints described in the
[HTTP API](api.md#storage-policy-audits). All reporting endpoints require
`Authorization: Bearer <IMAGE_API_KEY>`, regardless of `IMAGE_READ_AUTH`; the
service refuses to start if reporting is enabled without an API key. Inventory
runs only when the internal scheduler's quiet-period and optional UTC-window
conditions permit it.

The scanner streams object listings through OpenDAL and persists batches. A
completed scan atomically replaces the prior inventory; partial or failed
scans do not alter the last complete snapshot. Queries aggregate the SQLite
catalog and do not list storage on the request path. The data covers valid
objects with canonical image-slot WebP key paths under the current layout; the
scan reads metadata and does not decode object contents. Changes made directly
in LocalFS/S3 are reflected after a successful reconciliation, so consumers
should consider snapshot age and stale state. API mutations update the catalog
promptly through a durable journal; if storage and SQLite diverge during a
crash, startup recovery re-stats the object and converges to its actual state.
Before the first complete inventory, service-created objects are already
counted in an incremental catalog snapshot, but the response remains stale
because direct storage changes have not been discovered yet. Policy audits
require a completed full-inventory watermark.

Inventory queues object checks. A check skips image decoding when size, ETag,
and effective processing-policy fingerprint match the last result. Otherwise
it inspects format, animation, dimensions, and output size. Repairable policy
violations enqueue low-priority maintenance, which waits for the idle/window
gates and uses existing memory and CPU limits. S3-compatible stores use
conditional ETag writes; LocalFS compares metadata and writes under the
resource lock. The replacement is journaled and checked again. Invalid or
uninspectable inputs are recorded but are not automatically rewritten. The
authenticated usage API exposes aggregate counts and bytes. The shared
`/api/storage/views` API exposes full, Range, and conditional GET response
counts across processors, optionally filtered by processor, namespace, resource,
and slot. It lives under `/api/storage` so future video, XML, and other
processors can report into the same storage dashboard and catalog instead of
creating processor-specific metrics endpoints. The catalog and API support a
processor identifier now; currently only the image processor records events.
Video and XML examples are future integration points, not active counters. The
views API does not expose per-object verification or job progress. View events
use a bounded queue and batch writes so image GETs do not wait on SQLite. Counts
are approximate: they may lag by up to 250 ms in normal operation, events can be
dropped if the queue fills, and a crash can lose the unflushed batch. The
`dropped_events_since_startup` response field reports queue overflow for the
current process. PUT preserves accumulated image counts; DELETE resets counts
for the deleted image slot or resource.

`IMAGE_STORAGE_CATALOG_DB_PATH` selects the catalog database. When omitted, it
uses `storage-catalog.sqlite3` beside `IMAGE_JOB_DB_PATH`. Keep its SQLite WAL
files on the same persistent local volume; Docker's declared
`/var/lib/image-service` volume covers both databases by default.

`IMAGE_STORAGE_INVENTORY_INTERVAL_SECONDS` sets the interval between automatic
full reconciliations. Default: `3600` seconds; valid range `60..=2678400`.
The first scan is scheduled immediately but still waits for the scheduler's
idle/window rules. `POST /api/storage/reconcile` can enqueue a manual scan;
active manual requests are deduplicated.

`POST /api/storage/audits` creates a durable read-only scan of the latest
completed inventory. The job captures current effective processing defaults
and profiles, checks WebP format, animation, dimensions, and output bytes in
batches of ten, checkpoints progress, and waits for foreground traffic between
batches. `GET /api/storage/audits/{audit_id}` returns progress and
`GET /api/storage/audits/{audit_id}/findings` returns paginated violations.
Audits do not rewrite images. A missing or stale inventory should be refreshed
with reconciliation first. Findings and audit snapshots are retained in the
catalog until its SQLite data is removed; keep the catalog volume persistent.

### `IMAGE_MAX_INPUT_BYTES`

Maximum source image payload size accepted by upload methods (`POST` and `PUT`), in bytes. The multipart request limit adds 1 MiB for headers and framing. Must be a positive integer representable as `usize` and must fit the multipart limit arithmetic.

Default: `15728640` bytes (15 MiB), preserving the previous limit.

### `IMAGE_MAX_OUTPUT_BYTES`

Maximum size of the processed WebP object stored by the service, in bytes. Lossy quality is binary-searched from 100 to 0 using the same resampled image pixels. Must be a positive integer representable as `usize`.

Default: `102400` bytes (100 KiB).

### `IMAGE_OUTPUT_WIDTH` and `IMAGE_OUTPUT_HEIGHT`

Maximum output width and height in pixels. These are independent bounds, not exact dimensions: images within both limits keep their source dimensions, while exceeding either limit triggers a center crop to this aspect ratio and a downscale only if the cropped image still exceeds a bound. The service never enlarges an image to fill the bounds. Each value must be between `1` and `IMAGE_MAX_DECODE_DIMENSION`; profiles follow the same bound.

Defaults: `1024` pixels for both width and height.

### `IMAGE_MAX_DECODE_DIMENSION`

Maximum width or height accepted by the image decoder and maximum configured output side. Must be a positive `u32`; there is no project-defined pixel ceiling. The image decoder, configured allocation guard, checked memory estimate, and available processing budget determine what can be handled. Raising this value can increase decode, resize, and encode memory sharply.

### `IMAGE_MAX_DECODE_ALLOCATION_BYTES`

Per-image allocation limit passed to the image decoder. Must be positive and fit `u64` and the target's `usize`. This is a decoder guard, not a cap on the whole process RSS or all temporary processing buffers. Default: `268435456` bytes (256 MiB).

### `IMAGE_PROCESSING_MEMORY_BUDGET_BYTES`

Shared weighted admission budget for concurrent image processing, separate from the compressed upload-body budget and `IMAGE_MAX_CONCURRENCY`. It must fit at least one configured operation and the semaphore's permit capacity. Each operation reserves an estimate of `2 × IMAGE_MAX_DECODE_ALLOCATION_BYTES + 16 × maximum_output_width × maximum_output_height` bytes, rounded up to 1 MiB units; work waits for enough budget before entering the blocking processor. Startup rejects a budget that cannot fit one operation or whose estimate/permit conversion overflows. The estimate is a scheduling safeguard, not a promise that actual RSS will remain below this number.

Default: `1107296256` bytes (1,056 MiB), which permits two operations with the default 256 MiB decoder allocation and 1024×1024 maximum output bounds. If you increase the decoder limit or maximum dimensions, increase this budget too. Raising `IMAGE_MAX_CONCURRENCY` alone does not expand it. There is no project-defined budget ceiling; configure it for the deployment and leave adequate RSS headroom. The service does not measure RAM or cgroup limits automatically.

### `IMAGE_PROCESSING_PROFILES` and `IMAGE_NAMESPACE_PROFILES`

Optional JSON objects that define named WebP processing profiles and assign them to namespaces. Profiles may set `max_input_bytes`, `max_output_bytes`, `output_width`, and `output_height`. Omitted values inherit the corresponding global environment setting, which falls back to its built-in default when unset. See [Per-namespace processing profiles](#per-namespace-processing-profiles) for a complete example and validation behavior.

### `IMAGE_API_KEY`

Bearer token required by default for whichever read/write policies use `required`.

Example:

```dotenv
IMAGE_API_KEY=change-me
```

When configured, upload requests must contain:

```http
Authorization: Bearer <IMAGE_API_KEY>
```

By default both `IMAGE_READ_AUTH` and `IMAGE_WRITE_AUTH` are `required`, so the service will not start without a non-empty key. Clients send `Authorization: Bearer <IMAGE_API_KEY>`. Set either policy to `none` to make that class of operations public. Both must be explicitly `none` to disable authentication entirely. `GETMETHOD_AUTH` has been removed and causes a startup error if present.

### `IMAGE_READ_AUTH` and `IMAGE_WRITE_AUTH`

Independent authentication policies. Each accepts `required` or `none`; both default to `required`. A required policy needs `IMAGE_API_KEY` or startup fails.

```dotenv
IMAGE_READ_AUTH=required
IMAGE_WRITE_AUTH=required
```

For a public image catalog with protected uploads, use `IMAGE_READ_AUTH=none` and `IMAGE_WRITE_AUTH=required`. For a controlled environment without API authentication, explicitly set both to `none`.

### `IMAGE_RATE_LIMIT_READ_REQUESTS`, `IMAGE_RATE_LIMIT_WRITE_REQUESTS`, and `IMAGE_RATE_LIMIT_WINDOW_SECONDS`

Per-source-IP fixed-window request budgets. Defaults are 600 reads, 60 writes, and a 60-second window. A read/write request count of `0` disables that budget. Excess requests receive `429 Too Many Requests` with a `Retry-After` header. Limits are enforced per socket peer IP in-process; they are not shared across replicas and forwarded headers are not trusted. Shared IPs (including CGNAT users and proxy/CDN origin traffic) share the same budget. The API key does not currently provide per-client fairness. See [rate limits and observability](#rate-limits-and-observability) for deployment guidance.

### `IMAGE_METRICS_ENABLED`

Set to `true` to expose Prometheus metrics at `GET /metrics`. Defaults to `false`.

### `IMAGE_METRICS_AUTH`

Controls whether `GET /metrics` requires `Authorization: Bearer <IMAGE_API_KEY>`. Defaults to `true`. When metrics are enabled and authentication is required, startup fails unless `IMAGE_API_KEY` is configured. Set this to `false` only when a trusted network, firewall, or proxy already protects the endpoint. This setting is independent of `IMAGE_READ_AUTH` and `IMAGE_WRITE_AUTH`; disabling it makes metrics public even if image reads and writes remain protected.

### Log filtering and retention

Controls the `tracing` log filter. Logs are structured JSON written to stdout. Each event has fields such as a timestamp, a `level`, and a `message`; request completion events also include the request ID, method, route label, status, and duration. There are no bracketed prefixes like `[WARNING]` or `[DEBUG]`: severity is represented in the JSON `level` field. Rust tracing levels are `ERROR`, `WARN`, `INFO`, `DEBUG`, and `TRACE` (`WARN` is used instead of `WARNING`). The default filter is `info`; for example, `RUST_LOG=file_core=debug` enables debug events from the Core crate.

The service does not write log files or impose a file-size limit. Configure retention and rotation in the runtime or platform that collects stdout. Docker logging drivers, systemd/journald, and hosted log platforms each manage this according to their deployment. This keeps file permissions, disk quotas, and rotation policy outside the application.

### `IMAGE_PRESIGN_TTL_SECONDS`

Lifetime in seconds for presigned GET URLs. Defaults to `3600`; valid values are `1..=604800`.

### `IMAGE_CACHE_CONTROL`

Optional full Cache-Control override for image GET and HEAD responses. By default, cache lifetime comes from `IMAGE_CACHE_TTL_SECONDS` (60 seconds); responses use `public` when `IMAGE_READ_AUTH=none` and `private` when reads require authentication. Do not use `immutable` while slot URLs can be overwritten.

### `IMAGE_CACHE_TTL_SECONDS`

Cache lifetime in seconds for image GET and HEAD responses. Defaults to `60`. Set to `0` to emit `Cache-Control: no-store`. `IMAGE_CACHE_CONTROL`, when set, overrides this generated policy.

### `IMAGE_PUBLIC_BASE_URL`

Optional public origin used to create image URLs.

Example:

```dotenv
IMAGE_PUBLIC_BASE_URL=https://images.example.com
```

Without this option:

```text
/api/images/products/845/1
```

With this option:

```text
https://images.example.com/api/images/products/845/1
```

A trailing `/` in the configured value is removed automatically.

---

## Storage Configuration Summary

Local filesystem:

```dotenv
IMAGE_STORAGE_SCHEME=fs

# Optional
IMAGE_STORAGE_ROOT=/var/lib/image-service/images

# Optional
IMAGE_STORAGE_ATOMIC_WRITE_DIR=/var/lib/image-service/images/.tmp
```

Amazon S3:

```dotenv
IMAGE_STORAGE_SCHEME=s3
IMAGE_STORAGE_BUCKET=my-images
IMAGE_STORAGE_REGION=us-east-1

IMAGE_STORAGE_ACCESS_KEY_ID=...
IMAGE_STORAGE_SECRET_ACCESS_KEY=...
```

S3-compatible:

```dotenv
IMAGE_STORAGE_SCHEME=s3
IMAGE_STORAGE_BUCKET=my-images
IMAGE_STORAGE_REGION=us-east-1
IMAGE_STORAGE_ENDPOINT=https://s3-compatible.example.com

IMAGE_STORAGE_ACCESS_KEY_ID=...
IMAGE_STORAGE_SECRET_ACCESS_KEY=...
```

The HTTP API and logical image identifiers do not change when switching storage backends.

---
