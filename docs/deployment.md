[← Back to README](../README.md)

# Deployment

This document covers the current source-based deployment model and the runtime environment expected by File Infrastructure.

Storage is provided through OpenDAL. The currently compiled storage backends are:

- Local filesystem.
- S3.
- S3-compatible object storage.

The selected storage backend is a deployment concern and does not change the public HTTP API.

## Requirements

All deployments require:

- A Rust toolchain compatible with the project `rust-version`.
- Network access to the configured bind address.
- Access to the configured storage backend.

Filesystem deployments additionally require:

- Permission to create directories and write files below the configured storage root.

S3 and S3-compatible deployments additionally require:

- Network access to the object-storage service.
- Access to the configured bucket.
- Valid storage credentials or another authentication mechanism supported by the configured backend.

The service is a self-hosted server application and is not intended to be published as a reusable crates.io library.

## Customer Deployment Isolation

Deploy one File Infrastructure instance for each customer or operating organization. Give each instance its own API key, configuration, and storage credentials; use a separate filesystem location or bucket/prefix as appropriate. This separates customer data and helps keep application failures, configuration changes, and maintenance within that deployment. An ERP can serve multiple ERP tenants through its dedicated instance by assigning one or more stable namespaces to each tenant, for example separate namespaces for products and user profiles. Namespaces are only logical partitions: File Infrastructure does not authorize by namespace, and the instance API key covers all namespaces. The ERP must authenticate users and derive the selected namespace in its backend. See [Tenant Partitioning](tenant-partitioning.md) for examples and security limits. If deployments share a host, cluster, network, or storage system, those remain shared failure and security dependencies.

The published `v0.1.0` production-baseline release, under the earlier Image Service name, is used by two companies running an ERP developed by the project maintainer. In the maintainer's last report, in November 2026, no production errors or operational problems had been reported for that release.

---

## Environment File

For local or simple deployments:

```bash
cp .env.example .env
```

The application loads `.env` through `dotenvy` when present.

Do not commit the real `.env` file.

Storage credentials, API keys, and other secrets should be supplied through an appropriate secret-management mechanism in production.

---

## Running from Source

Install Rust using your preferred Rust toolchain, then run:

```bash
cargo run
```

For a release build:

```bash
cargo build --release
```

This builds the compatible file infrastructure using the default `images` feature.
Feature variants are:

```bash
cargo build --release --locked --no-default-features
cargo build --release --locked --no-default-features --features worker-protocol
cargo build --release --locked --no-default-features --features workers
cargo build --release --locked --no-default-features --features images,workers
cargo build --release --locked --no-default-features --features all
cargo build --release --locked --package worker-runtime --bin image-worker
```

Builds without `image-api` expose health/readiness and optional metrics but do
not expose image routes. The `worker-protocol` feature adds versioned worker/job
DTOs. The `images` feature includes the image API and local processor. The
`workers` feature includes the image API and authenticated worker dispatch but
does not link `processor-image`; set `IMAGE_WORKERS_ENABLED=true` and build the
separate `image-worker` executable from `worker-runtime`. Combining
`images,workers` enables local fallback if no worker is available. Both
synchronous `/api/images/...` and durable asynchronous `/api/image-jobs/...`
processing can use the worker. Synchronous handlers wait for a worker result
before responding; the image-job API returns `202 Accepted` and completes via
the durable scheduler.

The Dockerfile explicitly builds package `file_infrastructure`. Its default is
`FILE_INFRASTRUCTURE_FEATURES=images`; use `--build-arg FILE_INFRASTRUCTURE_FEATURES=workers`
for a worker-only Core with no in-process image processor, or `all` to include
both dispatch and local fallback. `worker-protocol` alone only builds the DTOs.
`Dockerfile.worker` builds the separate image-worker container:

```bash
docker build --tag file-infrastructure:local .
docker build --build-arg FILE_INFRASTRUCTURE_FEATURES=all --tag file-infrastructure:all .
docker build --build-arg FILE_INFRASTRUCTURE_FEATURES=workers --tag file-infrastructure:core-workers .
docker build --file Dockerfile.worker --tag file-infrastructure-image-worker:local .
```

Set `IMAGE_WORKERS_ENABLED=true` and the same `IMAGE_WORKER_AUTH_TOKEN` on Core
and each worker. For a local worker, set `IMAGE_WORKER_SOCKET_PATH` on Core and
`IMAGE_WORKER_CORE_SOCKET` on the worker to the same socket path. In Docker,
mount one dedicated shared volume at `/run/image-worker` in both containers,
then set both paths to `/run/image-worker/core.sock`. Both distroless images
run as UID 65532, matching the socket's owner-only permissions. This volume
contains only the socket, not the Core's SQLite data or image storage.

For a worker on another host, leave `IMAGE_WORKER_SOCKET_PATH` unset and set
`IMAGE_WORKER_CORE_URL` on the worker to the HTTPS URL of a trusted TLS proxy.
The worker verifies the server certificate and hostname by default. For a
private CA, set `IMAGE_WORKER_TLS_CA_CERT_PATH`. To require mutual TLS at the
proxy, configure `IMAGE_WORKER_TLS_CLIENT_CERT_PATH` and
`IMAGE_WORKER_TLS_CLIENT_KEY_PATH` on the worker and configure the proxy to
validate that client certificate. Core's plain HTTP listener must be reachable
only from the proxy on a private interface. `IMAGE_WORKER_AUTH_TOKEN` remains
required as a second application-level check. Remote worker URLs using plain
HTTP are rejected; loopback HTTP is allowed for development and smoke tests.

The worker sends liveness heartbeats while assignments run and uses capped
backoff when Core is unreachable. It re-registers after Core restarts. Set
`IMAGE_WORKER_HEARTBEAT_INTERVAL_SECONDS` lower than Core's
`IMAGE_WORKER_ASSIGNMENT_TIMEOUT_SECONDS` so a healthy worker does not appear
stale. Heartbeats do not extend the assignment deadline; configure the Core
timeout to cover expected processing time and network delays.

When the same hostname also serves public image requests, restrict only the
worker control paths (`/internal/workers/*`) to the VPN or worker network. Keep
`/api/images/*` and other intended public routes under their normal access
policy. Core still checks `IMAGE_WORKER_AUTH_TOKEN`; the proxy network rule is
an additional boundary. The examples below use `10.20.0.0/16` as a placeholder:
replace it with the actual source range workers use to reach the proxy.

Caddy example:

```caddyfile
api.example.com {
    route {
        @worker_outside_vpn {
            path /internal/workers/*
            not remote_ip 10.20.0.0/16
        }
        respond @worker_outside_vpn "Forbidden" 403
        reverse_proxy 127.0.0.1:3000
    }
}
```

Nginx example:

```nginx
server {
    server_name api.example.com;

    location ^~ /internal/workers/ {
        allow 10.20.0.0/16;
        deny all;
        proxy_pass http://127.0.0.1:3000;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-Proto $scheme;
    }

    location / {
        proxy_pass http://127.0.0.1:3000;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-Proto $scheme;
    }
}
```

These snippets show path-level access filtering; retain your existing TLS
certificate and renewal configuration. Caddy's `remote_ip` matches the direct
peer. If another proxy or CDN sits in front of Caddy, configure trusted proxy
handling before matching the client address, or enforce the restriction at the
network firewall. Do not make an untrusted forwarded-IP header the access
control. With local UDS configured on Core, worker control routes are not
served on its TCP listener, so this proxy rule applies to the remote TCP mode.
See the official [Caddy request matcher guide](https://caddyserver.com/docs/caddyfile/matchers)
and [Nginx access module documentation](https://nginx.org/en/docs/http/ngx_http_access_module.html)
for matcher and allow/deny behavior.

Core and worker must also share the configured image-storage backend. For
LocalFS, mount the same persistent storage volume at the configured
`IMAGE_STORAGE_ROOT` in both containers. For S3-compatible storage, configure
the same endpoint, bucket, region, and key prefix. Workers write only under
`__image_worker_results/`; Core uses OpenDAL to copy the result to its canonical
key, then a second durable job verifies destination/staging sizes and removes
the temporary object. Give the worker write permission to the result prefix
only when the backend supports prefix-scoped credentials. Core needs access to
copy, stat, and delete result objects and write canonical image keys. The
storage volume/bucket and Core's job database must be persistent for accepted
jobs to survive restarts.

The configured release workflow publishes the worker container separately as
`ghcr.io/agusquartz/image_service:worker-vX.Y.Z` with Linux `amd64` and `arm64`
variants, plus the moving `worker-latest` tag. The regular image tags continue
to refer to Core. The same release workflow attaches standalone Core and
`image-worker` binaries with SHA-256 checksums for both architectures.

Then run the generated binary.

The default bind address is:

```text
http://127.0.0.1:3000
```

Check the service:

```bash
curl -i http://127.0.0.1:3000/health
curl -i http://127.0.0.1:3000/health/ready
```

Expected status:

```text
204 No Content
```

---

## Release Build

For a production-oriented binary:

```bash
cargo build --release --locked
```

The resulting executable is created under:

```text
target/release/
```

The repository should commit `Cargo.lock`, and automated builds should use `--locked` so dependency resolution cannot silently change during CI or deployment.

## Distroless Docker Image

The `Dockerfile` uses multi-stage builds so the Rust compiler and build
dependencies stay out of the deployable image:

1. `builder` uses the Rust toolchain to compile the selected Cargo features for
   the requested target platform.
2. `binary` is a `scratch` export target containing only the compiled Linux
   executable. It is useful for release artifacts and is not the default
   container runtime.
3. `runtime` copies the executable and its writable state directory into a
   Distroless runtime image. It runs as the non-root Distroless user and does
   not include a shell, package manager, Rust toolchain, or source tree.

The Core and worker use Distroless `base-nossl`: both use Rustls for TLS and do
not need OpenSSL at runtime. The builder copies the required `libgcc_s` runtime
library into the image explicitly. This keeps unrelated OpenSSL packages out
of the runtime image and reduces its scanned package set.

Docker only includes the final target's filesystem layers in the resulting
image. BuildKit may retain builder layers in its local cache, but those cached
layers are not shipped to a registry with the runtime image. This reduces the
published image size and runtime contents; it does not make the executable
itself smaller. The Compose file, when used by a deployment, orchestrates
containers and settings; it is not what makes the image multi-stage or small.

Build the default runtime target:

```bash
docker build -t file-infrastructure:local .
```

To export just the platform-specific executable instead of building a runtime
image:

```bash
docker buildx build --platform linux/amd64 --target binary \
  --output type=local,dest=./dist/amd64 .
docker buildx build --platform linux/arm64 --target binary \
  --output type=local,dest=./dist/arm64 .
```

The exported Core executable is named `file_infrastructure`. Building for `linux/arm64` on an
Apple Silicon Mac targets the same Linux ARM64 platform used by Ampere and
cloud ARM instances; Docker Desktop supplies the Linux VM. Building for
`linux/amd64` on Apple Silicon may use emulation and is generally slower than
building on a native x86-64 runner.

The runtime stage uses Distroless and runs as its non-root user. The HTTP server must bind to `0.0.0.0` inside the container:

```bash
docker run --rm --read-only \
  --publish 127.0.0.1:3000:3000 \
  --tmpfs /tmp/image-storage:rw,nosuid,size=64m,uid=65532,gid=65532,mode=0755 \
  --mount type=volume,src=image-service-state,dst=/var/lib/image-service \
  --env IMAGE_BIND=0.0.0.0:3000 \
  --env IMAGE_STORAGE_SCHEME=fs \
  --env IMAGE_STORAGE_ROOT=/tmp/image-storage \
  --env IMAGE_STORAGE_ATOMIC_WRITE_DIR=/tmp/image-storage/.tmp \
  file-infrastructure:local
```

The image storage in this example is temporary, but the named volume preserves
the internal jobs database across container recreation. Keep that volume for
real deployments. For a fully volatile test, replace the named mount with
`--tmpfs /var/lib/image-service:rw,nosuid,size=64m,uid=65532,gid=65532,mode=0755`;
queued jobs and their checkpoints will then disappear with the container.

### Multi-architecture images and release binaries

The release build supports two Linux targets:

| Target | Intended systems |
|---|---|
| `linux/amd64` | x86-64 Linux servers and cloud instances. |
| `linux/arm64` | 64-bit ARM Linux, including Oracle Ampere instances, AWS Graviton, Azure Cobalt, and the Linux VM used by Docker Desktop on Apple Silicon. |

These providers use the same Linux ARM64 image format, so the service does not need vendor-specific builds. The build uses generic target settings rather than tuning the binary to the CPU that built it. Oracle documents Ampere Linux as `aarch64` ([OCI Arm-based compute](https://docs.oracle.com/en-us/iaas/Content/Compute/References/arm.htm)); AWS identifies Graviton as `arm64` ([EC2 instance specifications](https://docs.aws.amazon.com/ec2/latest/instancetypes/gp.html)); and Azure describes Cobalt as a 64-bit Arm CPU ([Azure Cobalt overview](https://learn.microsoft.com/en-us/azure/virtual-machines/sizes/cobalt-overview)). Docker selects the matching platform variant from a multi-platform image ([Docker multi-platform builds](https://docs.docker.com/build/building/multi-platform/)).

Apple Silicon is a macOS host, while these images are Linux containers; Docker Desktop runs the `linux/arm64` image in its Linux VM. This release does not include a native macOS executable.

Build either platform locally with Buildx:

```bash
docker buildx build --platform linux/amd64 --target runtime --tag file-infrastructure:local-amd64 --load .
docker buildx build --platform linux/arm64 --target runtime --tag file-infrastructure:local-arm64 --load .
```

The published `v0.1.0` baseline contains only a standalone Linux `amd64` binary and checksum; it predates Docker image distribution and worker binaries. For a later release, merge a deliberate version update in `Cargo.toml` to `main`. The Release workflow publishes the `amd64` Core binary and checksum, then explicitly dispatches the Docker workflow. That workflow builds Linux `amd64` and `arm64` Core and worker binaries, adds the remaining release assets, and publishes architecture-specific and multi-architecture GHCR tags. This explicit dispatch is needed because tags created by workflows using `GITHUB_TOKEN` do not trigger ordinary tag-push workflows. Manual version-tag pushes also run the Docker publication workflow directly. The configured pipeline has not yet been exercised by publishing a post-`v0.1.0` release.

The manifest tag lets Docker select the correct image automatically; pull a specific architecture only when needed:

```bash
RELEASE_TAG=vX.Y.Z
docker pull ghcr.io/agusquartz/image_service:$RELEASE_TAG
docker pull ghcr.io/agusquartz/image_service:$RELEASE_TAG-linux-amd64
docker pull ghcr.io/agusquartz/image_service:$RELEASE_TAG-linux-arm64
```

Version releases also update `latest`; ordinary pushes and merges that do not change the package version do not publish releases. The standalone executables are dynamically linked GNU/Linux binaries built against Debian 12 and need a compatible glibc on the host. The container images use a Debian 13 Distroless runtime, which provides the required runtime libraries while remaining compatible with binaries built against the older Debian 12 glibc baseline. Containers are the more portable option across Linux distributions. The existing `v0.1.0` release has no GHCR images; versioned container tags are configured for subsequent releases.

After the first image is published, set the GHCR package visibility to **Public** if customers should be able to pull it without registry credentials. Until then, GHCR may require authentication even though the repository itself is public.

The filesystem endpoint smoke test exercises the private/private default, public-read/private-write, private-read/public-write, explicitly unprotected policies, and explicitly public metrics; missing-key and removed-setting startup failures; rate-limit `429`/`Retry-After`; request IDs; authenticated-by-default Prometheus metrics; POST create-only behavior; PUT replacement; GET, HEAD, info, listing, slot/resource DELETE; processing profiles; invalid configuration; concurrent upload/delete races; client cancellation; and graceful shutdown during an active upload. It needs Docker, `curl`, and Python 3:

```bash
docker build -t file-infrastructure:local .
bash scripts/smoke_test.sh file-infrastructure:local
```

When the default local fixture `TEST_IMAGE_ORIGINAL.png` is absent, the script generates a deterministic PNG in its temporary directory and removes it on exit. It also generates a larger temporary PNG for rate-limited race, cancellation, and graceful-shutdown checks, so those tests do not depend on the size of the selected image. This keeps private/local test images out of Git while allowing clean checkouts and CI to run the same checks. Pass another local PNG/JPEG path as the script's second argument when you want to test a specific image.

### MinIO S3-compatible smoke test

The MinIO test starts a MinIO-compatible server and File Infrastructure on a private Docker network. Both use ephemeral containers and a `tmpfs` object directory; the script removes the containers and network on exit. It checks create-only and replace uploads, concurrent external S3 writes against GET snapshots (body and ETag must identify the same version), stale conditional validators, S3 GET/HEAD, metadata-bearing listings including a legacy slot above the configured limit, a namespace-specific processing profile, direct download through a presigned URL, slot deletion, recursive resource-level deletion, upload/delete races, and client cancellation. It pauses MinIO to simulate an unavailable S3 dependency: liveness must remain healthy, readiness must return `503 Service Unavailable`, and storage reads must recover after MinIO resumes. It also restarts File Infrastructure while MinIO remains available and confirms completed async job records and image objects remain accessible. The resource deletion test verifies idempotence and confirms that objects under a similarly named resource are preserved.

```bash
bash scripts/verify_phase1_phase2.sh ./TEST_IMAGE_ORIGINAL.png
```

The combined script builds the Distroless service image, runs the filesystem smoke test, pulls the MinIO-compatible test image if needed, and runs the S3-compatible smoke test. Both test backends use volatile storage and clean up their containers. Set `MINIO_IMAGE` to use a different MinIO-compatible image and `FILE_INFRASTRUCTURE_IMAGE` to choose the service image tag. The individual scripts can also be run separately. GitHub Actions runs both scripts on pushes and pull requests targeting `main` or `develop`; the MinIO test still runs if the LocalFS test fails, provided the runtime image built successfully. CI uses generated fixtures and does not require the local `TEST_IMAGE_ORIGINAL.png`.

Both smoke scripts also send invalid bytes to an occupied POST slot to verify the early `409 Conflict` (resource already exists) preflight, issue slot/resource DELETE while a rate-limited upload is still in progress, and cancel a separate upload. They verify that stale uploads return `409 Conflict` and cannot recreate deleted content, and that a cancelled upload leaves no stored object.

### Worker transport smoke tests

The worker smoke suite builds the Core without its in-process image processor
and exercises UDS, loopback TCP, and remote HTTPS through a temporary TLS proxy
that requires a client certificate. Each run restarts Core while the worker is
alive, verifies that the worker registers again, then checks asynchronous and
synchronous processing. The MinIO variant repeats the TLS worker flow with
Core and worker sharing an ephemeral S3-compatible bucket:

```bash
cargo build --locked --no-default-features --features workers --bin file_infrastructure
cargo build --locked --package worker-runtime --bin image-worker
WORKER_TRANSPORT=uds bash scripts/worker_smoke_test.sh
WORKER_TRANSPORT=tcp bash scripts/worker_smoke_test.sh
WORKER_TRANSPORT=tls bash scripts/worker_smoke_test.sh
bash scripts/worker_minio_smoke_test.sh
```

The TLS proxy and MinIO data are temporary and removed when the scripts exit.
The tests validate client-to-proxy TLS/mTLS and shared storage behavior; they do
not make Core a TLS server or provide per-job storage credentials.

## Versioned Releases

The published baseline and current package metadata declare version `0.1.0`. The initial `v0.1.0` release was created by manually running the **Release** GitHub Actions workflow on `main`; it attaches a Linux `amd64` executable and its SHA-256 checksum.

For later releases, merge a package-version update in `Cargo.toml` (and the corresponding `Cargo.lock` update, when required) into `main`. GitHub Actions compares the package version with the previous `main` commit and publishes a GitHub Release only when that version changed. Ordinary merges that keep the same version do not publish releases. Release notes are generated from merged pull requests and can be edited on GitHub after publication.

Download the executable and checksum from the matching GitHub Release. Verify the file with:

```bash
sha256sum -c image_service-v0.1.0-linux-amd64.sha256
```

The standalone executable is a Linux `amd64` GNU/Linux build and requires a compatible glibc on the host.

---

## Storage

File Infrastructure uses OpenDAL to provide backend-independent image storage.

The backend is selected at runtime using:

```dotenv
IMAGE_STORAGE_SCHEME=fs
```

or:

```dotenv
IMAGE_STORAGE_SCHEME=s3
```

Application-facing image identifiers remain unchanged when switching backends.

For example:

```text
products/845/01.webp
```

is a local filesystem path relative to the storage root when using `fs`, and an object key when using `s3`.

---

### Filesystem Deployment

Filesystem storage is the default backend:

```dotenv
IMAGE_STORAGE_SCHEME=fs
```

If no storage root is configured, File Infrastructure uses the operating system's local application-data directory.

Typical locations are:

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

A production server will usually configure an explicit location:

```dotenv
IMAGE_STORAGE_ROOT=/var/lib/image-service/images
```

The service process must be able to create directories and write files below that path.

#### Atomic Writes

Filesystem storage uses OpenDAL atomic writes.

Unless explicitly configured otherwise, the atomic-write directory is:

```text
<IMAGE_STORAGE_ROOT>/.tmp
```

For example:

```text
/var/lib/image-service/images/.tmp
```

It can be overridden:

```dotenv
IMAGE_STORAGE_ATOMIC_WRITE_DIR=/var/lib/image-service/tmp
```

The service process must also have permission to create and write to this directory.

A typical filesystem deployment therefore looks like:

```dotenv
IMAGE_BIND=127.0.0.1:3000

IMAGE_STORAGE_SCHEME=fs
IMAGE_STORAGE_ROOT=/var/lib/image-service/images

IMAGE_MAX_CONCURRENCY=2

IMAGE_API_KEY=change-me
```

---

### S3 Deployment

To store processed images in S3:

```dotenv
IMAGE_STORAGE_SCHEME=s3

IMAGE_STORAGE_BUCKET=my-images
IMAGE_STORAGE_REGION=us-east-1

IMAGE_STORAGE_ACCESS_KEY_ID=...
IMAGE_STORAGE_SECRET_ACCESS_KEY=...
```

The service process must be able to:

- Reach the configured S3 service.
- Authenticate successfully.
- Read objects.
- Write objects.
- Replace existing objects.

The bucket should exist and should have an access policy appropriate for the service.

Do not commit credentials to `.env` or source control.

In production, prefer the secret-management or credential mechanism appropriate to the deployment platform.

---

### S3-Compatible Deployment

S3-compatible services use the same backend with a custom endpoint when required.

Example:

```dotenv
IMAGE_STORAGE_SCHEME=s3

IMAGE_STORAGE_BUCKET=my-images
IMAGE_STORAGE_REGION=us-east-1
IMAGE_STORAGE_ENDPOINT=https://s3-compatible.example.com

IMAGE_STORAGE_ACCESS_KEY_ID=...
IMAGE_STORAGE_SECRET_ACCESS_KEY=...
```

This can be used with providers such as MinIO, Cloudflare R2, and other S3-compatible object stores.

Provider-specific endpoint, region, and authentication settings depend on the selected service.

---

## Bind Address

Default:

```dotenv
IMAGE_BIND=127.0.0.1:3000
```

Binding to loopback is appropriate when a reverse proxy runs on the same machine.

If the service must listen on all interfaces:

```dotenv
IMAGE_BIND=0.0.0.0:3000
```

Do this only with an appropriate firewall, reverse proxy, authentication policy, and TLS strategy.

---

## Reverse Proxy

A reverse proxy can provide:

- TLS termination.
- Request-size enforcement.
- Access logging.
- Rate limiting.
- Hostname routing.
- Additional security headers.
- Optional caching/CDN integration.

The application-level body and decoder limits should remain enabled even when equivalent proxy limits exist.

For filesystem deployments, the reverse proxy does not need direct access to stored images because retrieval continues through File Infrastructure.

For S3 deployments, the current API also retrieves stored images through File Infrastructure. Direct object-store delivery or presigned URLs are future possibilities rather than current behavior.

---

## Health Check

Use:

```text
GET /health
GET /health/live
GET /health/ready
```

A healthy HTTP process returns:

```text
204 No Content
```

`/health` remains an alias for `/health/live`; both return `204 No Content` (the process is running) and do not check storage. Configure the orchestrator liveness probe against either route.

`/health/ready` returns `204 No Content` (the instance is ready) when the service is accepting requests and OpenDAL can list at most one item at the storage root. It returns `503 Service Unavailable` (the instance is not ready) during shutdown, if storage is unavailable, or if the probe takes more than two seconds. The probe requires bucket-list permission for S3-compatible storage. Configure load balancers and orchestrators to use this route for readiness.

Health routes bypass API authentication and application rate limits.

## Graceful Shutdown

The process handles SIGTERM and SIGINT. It marks readiness false, stops claiming new background jobs, stops accepting new connections, and drains active HTTP requests for up to `IMAGE_SHUTDOWN_TIMEOUT_SECONDS` (25 seconds by default). It then drains the job dispatcher for up to the same timeout. If either deadline expires, remaining work may be interrupted; an active durable job keeps its lease and becomes eligible for recovery after that lease expires.

The container runtime's stop grace period must allow both the HTTP drain and the durable job dispatcher drain. Each can use up to `IMAGE_SHUTDOWN_TIMEOUT_SECONDS`; with the default, configure at least 60 seconds, for example:

```yaml
services:
  file-infrastructure:
    stop_grace_period: 60s
```

For `docker run`, use `--stop-timeout 60` or a larger value. A force stop or host failure can still interrupt active work; uploads are published only after processing finishes, but an interrupted request may need to be retried.

---

## Storage Backups

Backup strategy depends on the selected backend.

### Filesystem

Consider:

- Filesystem snapshots.
- Scheduled backup jobs.
- Replication.
- Storage quotas.
- Disk-space monitoring.

### S3-Compatible Storage

Consider:

- Bucket versioning.
- Replication.
- Lifecycle policies.
- Retention rules.
- Provider-specific durability settings.
- Storage quotas and billing alerts.

File Infrastructure itself does not currently manage backup policies.

---

## Production Checklist

Before public deployment:

- Use a release build.
- Keep `Cargo.lock` committed.
- Run CI successfully.
- Keep the private-read/private-write default and configure a strong `IMAGE_API_KEY`.
- Only set `IMAGE_READ_AUTH=none` or `IMAGE_WRITE_AUTH=none` when the exposure is intentional.
- Configure read/write rate limits for expected aggregate traffic and monitor `429` responses. CGNAT users and requests arriving through the same proxy/CDN IP share one budget; the service does not currently trust forwarded-IP headers.
- Keep `IMAGE_METRICS_AUTH=true` unless a trusted network or proxy protects `/metrics`; when enabled, metrics authentication requires `IMAGE_API_KEY`.
- Set `RUST_LOG` to the desired operational log level.
- Configure stdout log retention/rotation in the runtime or platform. For Docker's `json-file` driver, set `max-size` and `max-file`; the service itself does not write or rotate log files.
- Set a deliberate bind address.
- Select the intended storage backend.
- Verify storage connectivity and permissions.
- Verify filesystem permissions when using `fs`.
- Verify bucket access and credentials when using `s3`.
- Protect API keys and storage credentials.
- Put TLS in front of the service.
- Apply proxy/request limits.
- Configure logs and monitoring.
- Plan backups and storage quotas.
- Review [`security.md`](security.md).

---

## Future Deployment Improvements

Planned deployment improvements include:

- Docker Compose examples.
- Systemd guidance.
- Operational examples for log retention, metrics scraping, and alerting.
- Backup and restore automation and drills.
- Storage migration tooling.
- Direct-to-object-storage upload flows.
- Additional OpenDAL-backed storage services when required.

See the [Roadmap](../ROADMAP.md).

---
