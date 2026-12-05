[← Back to README](../README.md)

# HTTP API

This document describes the public HTTP surface of File Infrastructure.

## API Overview

The service exposes the following endpoints:

```text
GET  /health
GET  /health/live
GET  /health/ready

GET  /api/images/{namespace}/{resource_id}/{slot}
GET  /api/images/{namespace}/{resource_id}/{slot}/info
HEAD /api/images/{namespace}/{resource_id}/{slot}
POST /api/images/{namespace}/{resource_id}/{slot}
PUT  /api/images/{namespace}/{resource_id}/{slot}
POST /api/images/{namespace}/{resource_id}/{slot}/presign
DELETE /api/images/{namespace}/{resource_id}/{slot}
GET  /api/images/{namespace}/{resource_id}
DELETE /api/images/{namespace}/{resource_id}

POST /api/image-jobs/{namespace}/{resource_id}/{slot}
PUT  /api/image-jobs/{namespace}/{resource_id}/{slot}
GET  /api/image-jobs/{job_id}
POST /api/image-uploads/{namespace}/{resource_id}/{slot} (Tus session, create only)
PUT  /api/image-uploads/{namespace}/{resource_id}/{slot} (Tus session, create or replace)
HEAD /api/image-uploads/{upload_id}
PATCH /api/image-uploads/{upload_id}
DELETE /api/image-uploads/{upload_id}
OPTIONS /api/image-uploads
OPTIONS /api/image-uploads/{upload_id}

GET  /api/storage/usage
GET  /api/storage/views
POST /api/storage/reconcile
POST /api/storage/audits
GET  /api/storage/audits/{audit_id}
GET  /api/storage/audits/{audit_id}/findings
GET  /metrics
```

Tus routes are available only when `IMAGE_RESUMABLE_UPLOADS_ENABLED=true`;
storage usage routes require `IMAGE_STORAGE_USAGE_ENABLED=true`; `/metrics`
requires `IMAGE_METRICS_ENABLED=true`.

Example image identifier:

```text
namespace   = products
resource_id = 845
slot        = 2
```

The corresponding API URL is:

```text
/api/images/products/845/2
```

Image GET supports a single HTTP byte range and conditional `If-Range`; see [Byte-range downloads](#byte-range-downloads).

The corresponding backend-independent storage key is:

```text
products/845/02.webp
```

With the filesystem backend, this resolves to:

```text
<image-root>/products/845/02.webp
```

With S3 storage, `products/845/02.webp` is used as the object key.

## Storage Usage Reporting

Storage usage reporting and its background catalog pipeline are opt-in. Set
`IMAGE_STORAGE_USAGE_ENABLED=true` to enable the catalog, inventory,
verification, maintenance, and audit jobs together with the routes. The endpoints always require
`Authorization: Bearer <IMAGE_API_KEY>`, even when image reads are configured
as public. Enabling the feature without an API key prevents startup.

`GET /api/storage/usage` returns counts and byte totals from the current
catalog snapshot. Service writes are counted immediately, including before
the first full inventory finishes; `scan_status: "never"` and `stale: true`
make clear that direct storage changes have not yet been reconciled. Optional
query parameters narrow the result:

```text
GET /api/storage/usage?namespace=products
GET /api/storage/usage?namespace=products&resource_id=845
GET /api/storage/usage?namespace=products&resource_id=845&slot=1
```

`GET /api/storage/views` reports read-response counts from the shared storage
catalog. It is under `/api/storage` because these counts describe storage
activity across processors, while content routes remain under processor APIs
such as `/api/images`, `/api/video`, or `/api/xml`. The optional `processor`
filter selects one producer; omitting it aggregates all processors. The other
filters narrow the result to a namespace, resource, or slot when that processor
uses slots:

```text
GET /api/storage/views
GET /api/storage/views?processor=image
GET /api/storage/views?namespace=products
GET /api/storage/views?processor=image&namespace=products&resource_id=845&slot=1
GET /api/storage/views?processor=video&namespace=products&resource_id=845
GET /api/storage/views?processor=xml&namespace=products&resource_id=845
```

For example, a dashboard can request the views for image slot `1` of product
`845` with the fourth URL, or aggregate reads for that product's video with the
fifth URL. A processor without slots omits `slot`. The response `scope` echoes
the supplied filters; a `null` processor means the returned totals include all
processors. Processor IDs are lowercase identifiers such as `image`, `video`,
and `xml`, up to 64 characters.

Example response for one image slot:

```json
{
  "scope": {
    "processor": "image",
    "namespace": "products",
    "resource_id": "845",
    "slot": 1
  },
  "full_gets": 120,
  "range_gets": 8,
  "not_modified_gets": 35,
  "total_get_requests": 163,
  "last_updated_at_ms": 1796234567890,
  "dropped_events_since_startup": 0,
  "counts_are_approximate": true,
  "flush_interval_ms": 250
}
```

The storage catalog and query contract are processor-generic, but the current
HTTP image processor is the only producer of view events. Video and XML URLs
above illustrate the intended extension point; their counters remain zero
until those processors are implemented and record their GET responses.

The endpoint requires `IMAGE_STORAGE_USAGE_ENABLED=true` and
`Authorization: Bearer <IMAGE_API_KEY>`, just like the storage usage endpoint.
`full_gets` counts successful full-representation `200 OK` GET responses,
`range_gets` counts partial `206 Partial Content` responses, and
`not_modified_gets` counts conditional `304 Not Modified` GET responses.
`total_get_requests` is their sum. HEAD, failed requests, and unsatisfiable
ranges are excluded. A Range response is counted separately for each request;
these are HTTP read counts, not unique people or confirmed human views. A GET
that starts a response and then loses its client is included because the
service cannot know whether the client displayed the bytes.

The route only queries the local SQLite catalog. Successful GET counts are
coalesced in a bounded in-memory queue and flushed to SQLite in batches, at
least every 250 ms under normal operation. Counts can therefore lag briefly.
If the queue fills, new events are dropped instead of slowing image delivery;
`dropped_events_since_startup` reports process-wide drops across all processor
queues, even when the query filters to one processor. A process crash may also
lose events that had not yet reached SQLite. `counts_are_approximate` is always
true, and `last_updated_at_ms` identifies the latest persisted update within
the selected scope. The
endpoint is `Cache-Control: no-store`.

PUT preserves the resource's accumulated counts. Deleting a slot resets that
slot's counts; deleting a resource resets all its slot counts. A later
recreation starts with zero counts. The counters are not exported as
per-resource Prometheus labels, avoiding high-cardinality metrics.

The endpoint only reads the local SQLite catalog; it never scans LocalFS or
S3 synchronously. The response includes scan status, the last completed scan
time, snapshot age, and a `stale` flag. Counts cover objects with canonical
image-slot key paths following `{namespace}/{resource_id}/{slot}.webp`. POST,
PUT, and DELETE update catalog totals after their storage operation succeeds;
the mutation is journaled first so startup recovery can reconcile it if the
process exits between the storage write and catalog update. Direct external
storage edits become visible after the next successful full reconciliation,
so totals are prompt for service writes but are not a transactionally current
view of arbitrary backend changes.

The hourly inventory lists object metadata and schedules verification jobs.
Verification skips image decoding when object size, ETag, and effective
processing-policy fingerprint match the previous check. New or changed objects
are inspected, and repairable policy violations may be reprocessed in the
background during idle periods. Maintenance uses a conditional write so a
concurrent newer upload is not replaced. These per-object states and job
progress are internal; this API currently reports aggregate bytes and counts.

The response reports actual service storage usage; it does not contain a
customer subscription quota. The calling application can compare these totals
with its own contract or tenant records. This is a reporting endpoint, not an
atomic quota reservation: applications that must prevent concurrent uploads
from exceeding an entitlement need to reserve capacity in their own write
flow.

An ERP may query usage for any namespace it assigns to an authenticated
tenant, including separate namespaces for categories such as products and user
profiles. The service API key is instance-wide and the service does not enforce
that tenant-to-namespace mapping. The ERP backend must authorize the user and
derive the selected namespace. See [Tenant Partitioning](tenant-partitioning.md)
for examples.

`POST /api/storage/reconcile` requests an immediate reconciliation and returns
`202 Accepted` (request queued for background processing) with a durable job ID. The job still obeys the configured idle
period and UTC window. Repeated active manual requests are deduplicated.

The recurring interval defaults to one hour. The inventory writes a staging
snapshot in batches and promotes it only after the full scan succeeds; failed
or interrupted jobs leave the previous complete snapshot queryable. Keep both
the job database and catalog database on persistent local storage. The default
catalog path is `storage-catalog.sqlite3` beside `IMAGE_JOB_DB_PATH`.

### Storage policy audits

The same opt-in and API-key requirements apply to policy audits. Start an
asynchronous read-only audit using the current completed inventory snapshot:

```http
POST /api/storage/audits
Authorization: Bearer <IMAGE_API_KEY>
Content-Type: application/json

{"namespace":"products","resource_id":"845"}
```

The scope object may be empty to audit all inventoried image slots. `resource_id`
requires `namespace`; `slot` requires both. A successful request returns
`202 Accepted`, an audit ID, durable job ID, inventory watermark, stale flag,
and a fingerprint for the effective policy snapshot. If no completed inventory
exists, the request returns `409 Conflict` and asks for reconciliation first.

```text
GET /api/storage/audits/{audit_id}
GET /api/storage/audits/{audit_id}/findings?limit=50
GET /api/storage/audits/{audit_id}/findings?limit=50&after={next_cursor}
```

The status resource reports `queued`, `running`, `complete`, `retry_wait`,
`failed`, or `cancelled` plus counters for inspected, compliant, violating,
changed, and inspection-error assets. Findings are ordered by object key and
code; `limit` defaults to 50 and is capped at 200. Pass the returned URL-safe
opaque `next_cursor` as `after` to continue. These endpoints return
`Cache-Control: no-store`.

Audits capture the effective global and namespace-profile settings when they
start. They inspect objects from that inventory snapshot in small batches,
checkpoint progress in SQLite, wait for foreground traffic to become idle,
and resume from the last recorded object after a restart or retry. They decode
stored images without re-encoding them. Findings include non-WebP or animated
images, dimensions above the captured output bounds, output bytes above the
captured limit, invalid image data, and objects that changed or disappeared
after inventory. Oversized objects that exceed the service's configured
in-memory request ceiling are reported as `too_large_to_inspect` rather than
read into unbounded memory. The audit never modifies or repairs an object.

The inventory snapshot and object itself can change between inventory and
inspection. ETags and size are compared when available; a missing validator
means the audit cannot prove the object version was unchanged. The response
exposes the inventory time and staleness so results are not mistaken for a
transactional view of storage. Run reconciliation first when the newest
available inventory is needed.

---

## Upload Image

```text
POST  /api/images/{namespace}/{resource_id}/{slot}
PUT   /api/images/{namespace}/{resource_id}/{slot}
```

Both methods accept the same complete-image `multipart/form-data` request with an image field named `image`:

```text
image
```

When write authentication is required (the default), include:

```http
Authorization: Bearer <IMAGE_API_KEY>
```

The uploaded image payload is limited by `IMAGE_MAX_INPUT_BYTES` (15 MiB by default). The complete multipart request may include up to 1 MiB of framing overhead beyond that limit. Output is constrained by `IMAGE_MAX_OUTPUT_BYTES` (100 KiB by default) and maximum dimensions `IMAGE_OUTPUT_WIDTH` × `IMAGE_OUTPUT_HEIGHT` (1024×1024 by default). These dimensions are independent upper bounds, not an exact canvas: for example, 1024×576 fits the defaults and is kept at 1024×576. The service fully decodes and validates every input. A static WebP with no orientation transform that is within both dimension bounds and the byte limit is stored unchanged, without another lossy encode. If either bound is exceeded, the service center-crops to the configured aspect ratio and resizes down only if still necessary to fit; it never enlarges. Non-WebP inputs are encoded to WebP. Lossy WebP quality is searched from 100 down to 0. If quality 0 at the bounded dimensions still exceeds the byte limit, the service reduces dimensions further while preserving the cropped aspect ratio and resizing from the decoded pixels.

The source byte limit is counted from received multipart chunks, including when the request has no `Content-Length`; the selected namespace/profile limit is enforced as the chunks arrive. `Content-Length` and the part's `Content-Type` are optional hints. The service detects the format from the incoming bytes as they arrive; if a MIME type is supplied, it must match the detected format. The full image is then decoded and validated before processing. Missing or incorrect hints do not bypass the actual byte limit or format checks. Synchronous `POST` and `PUT` uploads retain at most `IMAGE_UPLOAD_MEMORY_THRESHOLD_BYTES` of received source in their own buffer (8 MiB by default); after crossing it, bytes are written to private backend staging until the multipart body is complete. Staged sources are read back for processing only after reserving memory for their full observed size. The threshold does not change the absolute input limit or the synchronous response contract.

`POST` creates an image only when that slot is empty and returns `201 Created`. If the slot already contains an image, it returns `409 Conflict` and leaves the stored image unchanged. `PUT` creates a missing image with `201 Created` or replaces an existing image with `200 OK`; use it when replacing a slot. A successful upload stays within the configured output byte limit. The service can return `422 Unprocessable Entity` only if the configured byte limit is too small even for a 1×1 WebP image.

For a slot already known to exist, `POST` checks for the conflict before reading and processing the multipart image. A final conditional storage write still protects against two concurrent create requests. Operations on one resource are coordinated within this service process: successful uploads publish in storage order, and a later successful `PUT` replaces the prior value. A slot `DELETE` invalidates uploads that began for that slot before the delete; a resource `DELETE` invalidates uploads that began for any slot in that resource. Those superseded uploads return `409 Conflict` and cannot recreate the deleted image after the delete response. Requests that begin after the delete can create or replace images normally. Coordination is in-memory and per process; it is not a durable job log or cross-replica lock.

The synchronous image endpoint still accepts complete-file `POST` and `PUT` multipart uploads; it does not patch an existing image representation. A **session** is a temporary, server-recorded upload attempt: it has an ID, a destination, a declared total length, an expiry, and a confirmed byte offset. “Optional” has two meanings here: an operator must enable this API with `IMAGE_RESUMABLE_UPLOADS_ENABLED=true` (it is disabled by default), and each client chooses to create a session instead of using the existing one-request upload. Existing clients and endpoints keep their current behavior. The session API follows Tus 1.0 and uses `PATCH` only to append confirmed upload bytes; it does not partially edit an already stored image.

### Resumable uploads (Tus 1.0)

Create a session with a known total length. Use `POST` for create-only semantics or `PUT` for create-or-replace semantics:

`OPTIONS /api/image-uploads` and `OPTIONS /api/image-uploads/{upload_id}`
advertise the supported Tus version, extensions, and checksum algorithm. Session
creation and `PATCH`/`DELETE` use `IMAGE_WRITE_AUTH`; session `HEAD` uses
`IMAGE_READ_AUTH`. Both policies require the bearer token by default.

```http
POST /api/image-uploads/products/845/1
Tus-Resumable: 1.0.0
Upload-Length: 120000
Authorization: Bearer <api-key>
```

The service returns `201 Created`, a `Location: /api/image-uploads/{upload_id}`, `Upload-Offset: 0`, `Upload-Length`, and `Upload-Expires`. `HEAD` on that location reports the confirmed offset and total length. Send each chunk using `PATCH /api/image-uploads/{upload_id}`, `Tus-Resumable: 1.0.0`, `Upload-Offset: <confirmed offset>`, and `Content-Type: application/offset+octet-stream`.

#### Two-chunk upload example

Suppose the client is uploading a 10-byte file whose bytes spell `abcdefghij`. The client keeps the session URL and the original file. The request body of each `PATCH` is the raw next part of that file:

```http
POST /api/image-uploads/products/845/1
Tus-Resumable: 1.0.0
Upload-Length: 10
Authorization: Bearer <api-key>
```

```http
HTTP/1.1 201 Created
Location: /api/image-uploads/7c6f...
Upload-Offset: 0
Upload-Length: 10
```

First chunk: bytes at zero-based positions `0` through `4`, which are `abcde`:

```http
PATCH /api/image-uploads/7c6f...
Tus-Resumable: 1.0.0
Upload-Offset: 0
Content-Type: application/offset+octet-stream
Authorization: Bearer <api-key>

abcde
```

```http
HTTP/1.1 204 No Content
Upload-Offset: 5
```

Second chunk: bytes at positions `5` through `9`, which are `fghij`:

```http
PATCH /api/image-uploads/7c6f...
Tus-Resumable: 1.0.0
Upload-Offset: 5
Content-Type: application/offset+octet-stream
Authorization: Bearer <api-key>

fghij
```

```http
HTTP/1.1 204 No Content
Upload-Offset: 10
```

When the offset reaches the declared length, the service validates and processes the assembled source, then stores the WebP using the normal image rules. The final PATCH waits for that work and returns `204` after the image is stored; it does not enqueue an `image-job` or return `202 Accepted`. Use `/api/image-jobs/...` when processing itself should happen asynchronously. If a connection drops before a PATCH is confirmed, the client sends `HEAD` to the session URL. For example, `Upload-Offset: 5` means the first five bytes were confirmed, so it resends starting at byte position `5`; it must not resend from byte `0`. A PATCH with a stale offset gets `409 Conflict` and does not append data. This same client pattern can guide future large-file processors such as video, but this API currently processes images only.

`Upload-Checksum: sha256 <base64-digest>` is optional; when supplied, only Tus `sha256` is accepted and a mismatch returns Tus checksum status `460 Checksum Mismatch`. A confirmed chunk returns `204 No Content` with the new `Upload-Offset`; `Upload-Status` reports `uploading`, `ready`, `finalizing`, or `completed`. An incorrect offset returns `409 Conflict` without changing the session. A disconnected or incomplete PATCH does not advance the offset. PATCH body frames stream into a private OpenDAL staging object while the server counts bytes and computes SHA-256; `IMAGE_RESUMABLE_UPLOAD_MAX_CHUNK_BYTES` (8 MiB by default) caps each PATCH. The server closes the staged object before committing its offset and checksum manifest in SQLite, so an offset is acknowledged only after the chunk is durable in the configured backend and its manifest transaction succeeds. Session status, expiry, offset, and chunk checksums/lengths live in the SQLite database; the chunk bytes do not. Persist both that database and the configured storage backend, including SQLite WAL files, to retain resumability across restarts. Staging objects are removed on session deletion/expiry and orphaned objects are cleaned at startup.

The final chunk triggers the existing image validation, optimization, and storage path; finalization verifies each staged chunk's length and checksum, then reconstructs the bounded source image for the current processor, which accepts the complete source in memory. A successful final PATCH waits for processing and storage and returns `204`; this is not the asynchronous `/api/image-jobs` flow. If processing fails after all bytes were confirmed, `HEAD` reports the offset and status; an empty `PATCH` at the final offset retries finalization, or `DELETE` discards the session. Sessions require `Upload-Length`, reject lengths above the namespace input limit with `413 Payload Too Large`, and expire according to `IMAGE_RESUMABLE_UPLOAD_TTL_SECONDS` (24 hours by default). Expired sessions are removed when new sessions are created or the expired session is accessed. Resumable transport bounds and persists network chunks, but image decode/processing still requires the complete compressed source in memory.

### Byte-range downloads

Image `GET` and `HEAD` responses advertise `Accept-Ranges: bytes`. A supported single `Range: bytes=start-end`, open-ended, or suffix range returns `206 Partial Content` with `Content-Range`, `Content-Length`, and available cache validators. An unsatisfiable range returns `416 Range Not Satisfiable` and `Content-Range: bytes */<length>`. Multiple or malformed ranges are ignored and return the full representation. `If-Range` returns a partial body only when its strong ETag or date still matches; otherwise the server returns the full current representation with `200 OK`. The handler obtains metadata first, then streams the complete body or asks OpenDAL to read only the selected interval; it does not load the complete object and slice it in memory. When available, ETag pins the storage read to the metadata version. LocalFS opens the file under the resource lock after rechecking metadata, then streams from that open handle. Backends without ETag do not incur a full-object hash on GET, so ETag can be absent and Last-Modified is used when available.

#### Download and resume example

For a 10-byte representation, the client can request the first five bytes:

```http
GET /api/images/products/845/1
Range: bytes=0-4
Authorization: Bearer <api-key>
```

```http
HTTP/1.1 206 Partial Content
Content-Range: bytes 0-4/10
Content-Length: 5
ETag: "version-abc"

abcde
```

To continue from byte `5`, the client asks for the rest and sends the ETag from the first response in `If-Range`:

```http
GET /api/images/products/845/1
Range: bytes=5-
If-Range: "version-abc"
Authorization: Bearer <api-key>
```

If the ETag still matches, the server returns `206 Partial Content` with `Content-Range: bytes 5-9/10` and the remaining bytes. If the object changed, the server returns `200 OK` with the complete current image instead; the client must discard the partial data it already collected and use the new full response. The ETag check prevents joining bytes from two different versions. A future video endpoint could use the same HTTP pattern for resuming large downloads, with video-specific byte and duration policies.

`Range` is a request for a slice, not a server-side size limit: a client can omit it or make repeated requests for the rest of the object. Image uploads are constrained by the effective `IMAGE_MAX_OUTPUT_BYTES` policy when the image is written, but GET does not re-apply that policy to older objects or objects changed outside this API. Streaming bounds application-side buffering; it does not cap total bytes sent, network egress, or transfer duration. `IMAGE_MAX_DOWNLOADS_IN_FLIGHT` (64 by default) bounds simultaneous GET streams per process, and `IMAGE_DOWNLOAD_STREAM_CHUNK_BYTES` (256 KiB by default) controls the read chunk target. Storage/proxy timeouts and container/network egress policies remain deployment controls.

The service validates the route parameters, reads the multipart image, verifies the source format, processes the image, and stores the resulting WebP in the requested slot.
Upload admission reserves an upload slot and the configured receive-memory threshold before reading multipart data. A staged image extends that reservation to cover its complete source before it is loaded for decoding; if the additional budget is unavailable, the request returns `503 Service Unavailable` with `Retry-After: 1` and the temporary source is removed. When upload slots or the initial memory budget are unavailable, `POST` and `PUT` also return `503 Service Unavailable` with `Retry-After: 1`; the JSON error is `Upload processing capacity is temporarily busy; retry later.` This indicates temporary server capacity pressure, not that the image exceeded `IMAGE_MAX_INPUT_BYTES`; an image over that configured input limit returns `413 Payload Too Large`. A multipart read that exceeds `IMAGE_UPLOAD_READ_TIMEOUT_SECONDS` returns `408 Request Timeout`.
Processing uses the optional profile assigned to the namespace. Profiles can override the input byte limit, output byte limit, and maximum output dimensions; fields they omit inherit the existing global environment settings. Unassigned namespaces keep the current global behavior.

A successful response looks like:

```json
{
  "namespace": "products",
  "resource_id": "845",
  "slot": 2,
  "url": "/api/images/products/845/2",
  "size_bytes": 183421
}
```

If `IMAGE_PUBLIC_BASE_URL` is configured, `url` is absolute.

Repeated `POST` requests do not replace an image; use `PUT` to replace it.

### Choosing synchronous or asynchronous uploads

Choose the synchronous `/api/images/...` routes when the calling operation
needs the optimized image result immediately. Processing may run in Core or in
a separately configured image worker; either way, a successful `POST` or `PUT`
returns only after validation, image processing, and storage finish, so the client
can immediately use the returned image URL or request the image. This fits a
small interactive upload where the user can wait for completion and the caller
needs a definite success or error in the same request. When using a worker,
Core waits for that worker within the HTTP request; use `/api/image-jobs/...`
instead if the client should not keep the request open while processing runs.
The worker assignment timeout bounds this wait; align client and proxy request
timeouts with `IMAGE_WORKER_ASSIGNMENT_TIMEOUT_SECONDS`.

Choose `/api/image-jobs/...` when the surrounding software should accept work
without holding its own request open for image processing. This fits bulk ERP
imports, background synchronization, user interfaces that can show a pending
state, or application servers with short HTTP/proxy timeouts. The upload body
still has to reach File Infrastructure before it returns `202 Accepted`; image decode,
optimization, and publication happen afterward. Async processing therefore
does not make a slow client upload resumable. Use the optional Tus
`/api/image-uploads/...` API when the transfer itself must resume after a
connection interruption.

A typical consumer can handle the two flows like this:

1. For synchronous upload, send `POST` for a new slot or `PUT` for replacement;
   after success, store/use the returned URL. A browser may preview its local
   file while the request is in progress, then switch to the optimized URL.
2. For asynchronous upload, send the same multipart `image` field to
   `/api/image-jobs/...`, save the returned `job_id` and `status_url`, and show
   the operation as pending. The browser can preview its local file while
   waiting; the service URL is ready only after the job status is `succeeded`.
3. Poll the returned status URL using its `Retry-After` guidance with a small
   client-side jitter. On `succeeded`, consume the result URL and output size;
   on `failed`, report the failure and let the application decide whether to
   offer a retry. Do not create another logical upload just because the job is
   still `queued` or `processing`.

For an ERP or other backend, persist the operation state and a stable
`Idempotency-Key` in the caller's own job/outbox record before retrying an
ambiguous network failure. Retry the same method, destination, body, and key;
after receiving `202`, poll the job rather than resubmitting it. Apply bounded
retries with jitter for temporary `429`/`503` responses, and treat validation
and authorization errors as permanent until the request or credentials are
corrected. A `202` means accepted for processing, not that the resource can
already be fetched.

#### ERP product form example

Async upload works well when the ERP can save a product while its image is
pending. The following `image_state` values are application-side examples;
they are not fields returned or managed automatically by File Infrastructure.

1. The user selects an image. The browser displays a local preview immediately
   and sends the product form and file to the ERP backend.
2. The ERP saves the product. For a new image, it records `image_state=pending`.
   For an edit that already has an image, it keeps the current image URL marked
   ready while recording that a replacement is pending.
3. The ERP backend sends the file to File Infrastructure using `POST
   /api/image-jobs/{namespace}/{resource_id}/{slot}` for a new slot, or `PUT` to
   that route to create or replace a slot. It keeps the File Infrastructure API key
   on the backend; do not expose that key in browser code. The ERP stores the
   returned `job_id`, `status_url`, and its stable `Idempotency-Key` alongside
   the pending operation.
4. The browser can leave the form or show “image processing” while the ERP
   backend checks `GET /api/image-jobs/{job_id}` at the suggested interval.
   The browser may keep showing its local preview during this time.
5. On `succeeded`, the ERP stores the result URL and output size and marks the
   image ready. On `failed`, it marks the pending upload failed and offers a
   retry. For replacement, the old URL remains usable until the new job
   succeeds, so the ERP should keep that URL if the replacement fails.

This flow lets the user save product details without waiting for image
optimization, while the ERP remains the source of truth for whether its own
product record is ready. If product creation must fail whenever its image
cannot be processed, use the synchronous route or keep the product in an
application-side pending state until the job succeeds. Async processing does
not make the browser-to-ERP or ERP-to-service file transfer resumable; use the
Tus API when the upload transfer itself needs resume support.

### Asynchronous image processing

The synchronous endpoints above keep their existing behavior. To explicitly
queue processing instead, use the separate image-job routes:

```text
POST /api/image-jobs/{namespace}/{resource_id}/{slot}  # create-only
PUT  /api/image-jobs/{namespace}/{resource_id}/{slot}  # create or replace
GET  /api/image-jobs/{job_id}                          # get status/result
```

The request uses the same multipart `image` field, configured write-auth
policy (`IMAGE_WRITE_AUTH`, `required` by default), namespace
profile, input limits, slot rules, and detected-format checks as synchronous
uploads. The API streams the original into the configured storage backend's
service-reserved `__image_jobs/` staging prefix, then persists a processing job in the
SQLite/WAL scheduler. It returns `202 Accepted` only after both staging and job
creation succeed. The response contains `job_id`, `status_url`, and the
destination; `Location` points to the status URL and `Retry-After: 2` suggests
when to poll next. A full queue returns `503 Service Unavailable` with
`Retry-After: 1`.

`202 Accepted` means queued, not fully decoded and published. Path, slot,
capacity, byte-count, and any detectable unsupported-format or MIME mismatch
checks happen while receiving the body. Full decode and image-policy
processing happen in the worker, so malformed or undecodable content can
later produce a `failed` job. On success, the status
result includes the final image URL and output size. A browser can preview its
local selected file while the job is pending, then load the returned service
URL after status becomes `succeeded`.

`GET /api/image-jobs/{job_id}` follows `IMAGE_WRITE_AUTH` (`required` by
default) and returns only image-processing job details; it is not a general
scheduler inspection API.
Statuses are `queued`, `processing`, `retry_wait`, `succeeded`, `failed`,
`cancelled`, and `superseded`. POST conflicts if the object exists or any
active async job already owns the target slot. A new PUT supersedes an older active async job for
the same resource; target locking and cancellation checks prevent the older
job from publishing after the newer one. Synchronous POST/PUT/DELETE operations
also cancel queued work for their target. Resource DELETE cancels active image
jobs for that resource. During an async PUT, GET continues to serve the
previously published image until the replacement is ready.

The `__image_jobs/` and `__image_worker_results/` prefixes are reserved by the
service but do not establish separate filesystem or bucket ACLs. Restrict
direct access to the configured storage backend using its normal permission
controls. When remote worker dispatch is enabled, Core and worker must share
the configured storage backend; workers write per-attempt outputs to the
`__image_worker_results/` prefix, and Core copies, verifies, then deletes them
through separate durable jobs.

`Idempotency-Key` is optional and accepts 1 to 128 visible ASCII characters.
Repeating the same key with the same method, destination, and content returns
the existing job; reusing it for a different request returns `409 Conflict`.
Queue capacity is configurable through `IMAGE_ASYNC_MAX_JOBS` and
`IMAGE_ASYNC_MAX_STAGED_BYTES`. Staged objects and SQLite job records must live
on persistent storage if accepted work must survive container restarts.

#### Client retries

For `429 Too Many Requests` and retryable `503 Service Unavailable` responses,
clients should use `Retry-After` as the minimum wait before trying again. The
service currently returns `Retry-After: 1` for `503` responses and a
rate-limit-specific value for `429`. Add randomized positive jitter so many
clients do not retry together. If the response has no `Retry-After`, use a
bounded exponential backoff with jitter. Set a maximum retry count and an
overall deadline appropriate for the calling application; exact delays and
attempt counts are client policy, not API guarantees.

A connection reset or timeout has an unknown outcome: the server may have
accepted the upload even though the client did not receive its response. For
`/api/image-jobs`, retry the identical method, destination, and body with the
same `Idempotency-Key` on every attempt. Admission limits can also return
`503` while a duplicate is being staged, before the service checks that key,
so the replay itself may need another bounded retry. Once a request returns
`202 Accepted`, poll its `status_url` instead of submitting a new logical job.
These idempotency guarantees apply to the asynchronous image-job endpoints;
the synchronous `/api/images` endpoints do not document this key as a
deduplication mechanism. Do not retry permanent validation or authorization
errors as if they were capacity responses.

---

## Fetch Image

```text
GET /api/images/{namespace}/{resource_id}/{slot}
```

Successful responses return the stored WebP bytes.

Current response headers include the content and security headers below. Storage validators are included only when available from the backend:

```http
Content-Type: image/webp
X-Content-Type-Options: nosniff
```

When available, responses also include `ETag` and `Last-Modified`.

Reads require the configured `IMAGE_API_KEY` bearer token by default. Set `IMAGE_READ_AUTH=none` to make GET, HEAD, resource listing, image information, and presigned URL creation public. `IMAGE_WRITE_AUTH` independently controls POST, PUT, and DELETE. The service fails to start if a required policy has no API key.

GET and HEAD return `Cache-Control` with a 60-second default lifetime. Responses are `public` when `IMAGE_READ_AUTH=none` and `private` when reads require authentication. `IMAGE_CACHE_TTL_SECONDS=0` sets `no-store`; `IMAGE_CACHE_CONTROL` can override the complete policy. GET supports `If-None-Match` and `If-Modified-Since`, returning `304 Not Modified` when the stored representation has not changed. GET and HEAD use storage-provided ETags when available and do not hash the complete object to synthesize one; without a storage ETag, the response may omit `ETag`. A fresh cached response can remain in use for up to its TTL after a PUT; ETag does not force an earlier check. `immutable` is unsuitable while uploads can replace content at the same URL.

When a conditional GET matches storage metadata, the service confirms that version before returning `304 Not Modified` (the cached representation is still valid). S3-compatible storage with an ETag uses a conditional one-byte range read; LocalFS checks again while holding the resource operation lock. This avoids reading the full image while preventing stale metadata from producing a false 304. If a backend provides no ETag, GET does not compute a SHA-256 fallback; an available `Last-Modified` value can still be used for date conditions. For a `200 OK` response, the service opens a streaming reader from the metadata: LocalFS rechecks and opens under the resource lock, and backends with conditional-read support use `If-Match` when an ETag is available. Without a storage validator, cross-process external writes cannot be proven unchanged by the service. Repeated changes detected while opening a reader return `503 Service Unavailable` (retry the request) rather than pairing one version's body with another version's validators.

## Image Information

```text
GET /api/images/{namespace}/{resource_id}/{slot}/info
```

Returns storage size and available validators plus the output format, dimensions, and active namespace processing profile. Unassigned namespaces report `default`.

```json
{
  "namespace": "products",
  "resource_id": "845",
  "slot": 2,
  "size_bytes": 183421,
  "format": "webp",
  "width": 1024,
  "height": 1024,
  "profile": "default",
  "etag": "\"a9f2...\"",
  "last_modified": "Mon, 09 Nov 2026 12:30:00 GMT"
}
```

The `profile` field reports the profile currently assigned to the namespace; it is not persisted per image. Changing a profile affects future uploads and does not reprocess images already stored. This endpoint reads the stored image to inspect its dimensions; if storage does not provide an ETag, it computes a SHA-256 ETag from that snapshot. This full-object read is specific to the information endpoint; regular GET/HEAD responses do not hash the complete object.

---

## List Images for a Resource

```text
GET /api/images/{namespace}/{resource_id}
```

Returns the existing WebP slots in ascending order. Each entry includes its URL, byte size, and available ETag and Last-Modified metadata. Use the per-image `/info` endpoint for dimensions and complete image metadata. An empty resource returns `200 OK` with an empty `images` array.
The response includes `max_creatable_slot`, the current `IMAGE_MAX_SLOTS` ceiling. It does not mean that slot is vacant; POST to an occupied slot still returns `409 Conflict`. Existing slots above the ceiling are still listed and remain readable/deletable.

```json
{
  "namespace": "products",
  "resource_id": "845",
  "max_creatable_slot": 5,
  "images": [
    {
      "slot": 1,
      "url": "/api/images/products/845/1",
      "size_bytes": 183421,
      "etag": "\"a9f2...\"",
      "last_modified": "Mon, 09 Nov 2026 12:30:00 GMT"
    }
  ]
}
```

Listing uses OpenDAL's prefix listing and metadata, so the HTTP and application layers behave the same with LocalFS and S3-compatible storage.

## Check an Image

```text
HEAD /api/images/{namespace}/{resource_id}/{slot}
```

Returns `200 OK`, `Content-Type: image/webp`, and `Content-Length` when the image exists. The response has no body. Available `ETag` and `Last-Modified` validators are returned. Conditional HEAD requests can return `304 Not Modified`. Missing images return `404 Not Found`.

## Delete an Image

```text
DELETE /api/images/{namespace}/{resource_id}/{slot}
```

When `IMAGE_WRITE_AUTH=required` (the default), include `Authorization: Bearer <IMAGE_API_KEY>`. Deleting an existing or missing slot returns `204 No Content`, making the operation idempotent.

## Delete a Resource

```text
DELETE /api/images/{namespace}/{resource_id}
```

Follows `IMAGE_WRITE_AUTH` (required by default). It recursively removes every object under the exact resource prefix and returns `204 No Content`, including when the resource is empty or already deleted. The prefix boundary prevents deleting similarly named resources. OpenDAL handles filesystem directory and object-storage prefix semantics behind the storage layer.

## Presigned Read URL

```text
POST /api/images/{namespace}/{resource_id}/{slot}/presign
```

Returns a short-lived URL that allows a client to GET the stored image directly from object storage:

```json
{
  "method": "GET",
  "url": "https://storage.example.com/...",
  "headers": {},
  "expires_in": 3600
}
```

The expiration is configured with `IMAGE_PRESIGN_TTL_SECONDS` (default `3600`, maximum `604800`). Presigned reads require the backend to support OpenDAL's `presign_read` capability. Filesystem storage returns `501 Not Implemented`; no presigned write URL is provided.

---

## Health

```text
GET /health
GET /health/live
GET /health/ready
```

`/health` remains a backwards-compatible alias for `/health/live`. Both return `204 No Content` (the process is running) without checking storage, so an orchestrator can restart the process only when it is unresponsive.

`/health/ready` returns `204 No Content` (the instance is ready) only while the server is accepting requests and a bounded OpenDAL storage check succeeds. It returns `503 Service Unavailable` (the instance is not ready) while shutting down, when storage is unavailable, or when the storage check exceeds its two-second timeout. The check lists at most one entry at the storage root; S3 credentials must allow the corresponding bucket-list operation. Health routes bypass application rate limits and authentication.

---

## Error Responses

Errors are returned as JSON.

Example:

```json
{
  "error": "Image not found"
}
```

Common HTTP statuses include:

```text
200 OK
201 Created
202 Accepted (request queued for background processing)
204 No Content
206 Partial Content
304 Not Modified
400 Bad Request
401 Unauthorized
404 Not Found
408 Request Timeout
409 Conflict
413 Payload Too Large
415 Unsupported Media Type
416 Range Not Satisfiable
422 Unprocessable Entity
429 Too Many Requests
460 Checksum Mismatch (Tus checksum extension)
500 Internal Server Error
501 Not Implemented
503 Service Unavailable
```

Internal storage-backend or application details are not returned directly to clients.

---

## Route Parameter Rules

The API validates all image identifiers before they reach storage.

### `namespace`

- Required.
- Maximum 32 characters.
- Lowercase ASCII letters, digits, `-`, and `_` only.

### `resource_id`

- Required.
- Maximum 100 characters.
- ASCII letters, digits, `-`, and `_` only.

### `slot`

Slots are one-based values from `1` to `255`. `IMAGE_MAX_SLOTS` defaults to `5` and controls the highest slot number that can be created with POST or with PUT when no image exists there. Lowering it does not affect GET, HEAD, info, presigned reads, listings, DELETE, or PUT replacement of an existing higher slot.

```text
IMAGE_MAX_SLOTS=12  # newly creatable slots are 1..=12
```

See [Configuration](configuration.md) for the complete validation and processing policy.

---

## Client Examples

See [Client Examples](clients.md) for cURL, JavaScript, Java, Python, and Rust examples.
