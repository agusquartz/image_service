# Local performance benchmarks

This harness runs the same upload-then-fetch workload across the complete matrix:

| Axis | Variants |
|---|---|
| Linux executable packaging | exported standalone binary, project runtime image |
| Linux target | `arm64`, `amd64` |
| Storage | LocalFS, MinIO S3-compatible |

The harness stores run metadata, HTTP samples, resource samples, and operation summaries in `bench/results/benchmarks.sqlite`. It also creates `bench/results/latest.html` with p95 latency, maximum CPU, maximum memory usage, and a result table. These result files are local artifacts and should not be committed unless you deliberately want to publish benchmark data.

## Contents

- [Run the full matrix](#run-the-full-matrix)
- [What is measured](#what-is-measured)
- [Interpretation and limits](#interpretation-and-limits)
- [Progressive capacity test](#progressive-capacity-test)
  - [Exploratory synchronous vs. asynchronous results](#exploratory-synchronous-vs-asynchronous-results)
  - [Concurrent follow-up: five instances, alternate limits, and slow clients](#concurrent-follow-up-five-instances-alternate-limits-and-slow-clients)
- [Prepare a native Linux/amd64 host](#prepare-a-native-linuxamd64-host)

## Run the full matrix

Requirements: Docker Desktop running with the `desktop-linux` Buildx builder, `curl`, Python 3, the repository fixture `TEST_IMAGE_ORIGINAL.png`, and enough free disk for BuildKit caches and downloaded images.

```bash
python3 scripts/bench_local.py
```

The default test ramps through 1, 4, 8, and 16 virtual users, spending 15 seconds at each level, then ramps down. Each iteration sends a create-only `POST` to a unique resource and fetches the optimized result with `GET`; this avoids accidentally turning repeated uploads into replacements or duplicate-slot conflicts. The report keeps `post_create` and `fetch` samples separate. API rate limits are disabled for this isolated benchmark so they do not cap the load generator. The application processing limit remains at its configured default of two simultaneous jobs.

Use shorter runs while developing the harness:

```bash
python3 scripts/bench_local.py --stage-seconds 2
```

For a bounded stress ramp, increase the virtual-user targets and repeat each
matrix combination. The run below ramps toward 64 VUs over four 15-second
intervals, then repeats the full matrix once. SQLite stores latency percentiles
for each ramp interval. These are ramp measurements, not steady-state plateaus.

```bash
python3 scripts/bench_local.py --stage-seconds 15 --vu-levels 1,8,32,64 --repeats 2
```

The harness accepts at most 128 VUs and five repeats. Large image uploads can
queue behind the app's two concurrent processing slots, so watch the per-stage
latencies and error counts instead of treating VU count as completed request
volume.

Use multiple fixtures by running the harness once per image; all runs append to
the same local SQLite database. Each run records the fixture's SHA-256 and byte
length, so results remain distinguishable:

```bash
python3 scripts/bench_local.py --fixture ./fixtures/small.png
python3 scripts/bench_local.py --fixture ./fixtures/large.jpg
```

Tune processing concurrency against the same matrix with:

```bash
python3 scripts/bench_local.py --arches arm64 --modes docker \
  --storages localfs,minio --concurrency 3 --profile-processing
```

Repeat with `--concurrency 2` and `--concurrency 4` for comparison. The optional
processing profile adds per-upload queue wait, decode, and WebP compression
timings to `processing_samples` and the HTML report. Profiling adds a debug log
event for each processed image, so use it for focused runs rather than ordinary
production traffic.

Run only selected combinations by passing comma-separated values:

```bash
python3 scripts/bench_local.py --arches arm64 --modes docker --storages localfs,minio
```

## What is measured

- k6 response-duration samples, status, request method, operation label, failed-request samples, and request throughput.
- Docker CPU percentage, memory usage/limit, network I/O, block I/O, and PIDs sampled during each run.
- Repository SHA, host/target architecture, packaging mode, storage backend, fixture SHA-256, Docker version, VU schedule, and result state.

Useful SQLite queries:

```sql
SELECT target_arch, emulation, mode, storage, operation, requests, errors,
       round(rps, 2) AS rps, round(p95_ms, 1) AS p95_ms,
       round(cpu_max_pct, 1) AS cpu_max_pct,
       round(mem_max_bytes / 1048576.0, 1) AS max_mib
FROM runs JOIN summaries USING (run_id)
ORDER BY target_arch, mode, storage, operation;
```

Compare the stress ramp intervals across repeats:

```sql
SELECT target_arch, emulation, mode, storage, stage_vus AS ramp_target,
       operation, sum(requests) AS requests, sum(errors) AS errors,
       round(avg(rps), 2) AS avg_rps,
       round(avg(p95_ms), 1) AS avg_p95_ms
FROM runs JOIN stage_summaries USING (run_id)
WHERE scenario LIKE 'ramp_1_8_32_64%'
GROUP BY target_arch, emulation, mode, storage, ramp_target, operation
ORDER BY target_arch, storage, mode, ramp_target, operation;
```

Inspect time spent inside the image pipeline:

```sql
SELECT r.scenario, count(*) AS images,
       round(avg(p.queue_wait_us) / 1000.0, 1) AS queue_avg_ms,
       round(avg(p.decode_us) / 1000.0, 1) AS decode_avg_ms,
       round(avg(p.compression_us) / 1000.0, 1) AS compression_avg_ms,
       round(avg(p.processing_us) / 1000.0, 1) AS processing_avg_ms
FROM runs r JOIN processing_samples p USING (run_id)
GROUP BY r.scenario
ORDER BY r.started_at;
```

Each reported target is the end of a 15-second linear ramp interval (for
example, the `64` interval ramps from 32 toward 64 VUs); it is not a steady
64-VU plateau.

## Interpretation and limits

- On an ARM64 Mac, the `arm64` target runs natively in Docker Desktop and `amd64` runs under emulation. The latter is useful for compatibility checks and a rough comparison, not a replacement for benchmarking on a native x86-64 Linux host.
- The binary mode exports the Linux executable from the Docker build and bind-mounts it into the same Distroless runtime base. Linux executables cannot run directly on macOS, so this keeps the binary test in a Linux container. The Docker mode runs the repository's built runtime image. Both modes use the same executable and OS/architecture; the comparison is primarily packaging/startup, not a claim that containers add a large per-request penalty.
- LocalFS is mounted on ephemeral Docker tmpfs, and MinIO stores data in ephemeral tmpfs. These runs avoid persistent test data and measure the service/storage path without measuring real disk durability or physical-drive latency. To study disk I/O, change the harness to use disposable Docker volumes and label those runs separately.
- Docker Desktop's CPU and memory allocation affect all results. Keep those settings fixed between comparisons and repeat each matrix several times; compare medians rather than a single run.
- The fixture is the repository's `TEST_IMAGE_ORIGINAL.png`. For broader results, add representative small, medium, and large image fixtures and include each fixture hash in the database.

The harness removes its application containers, temporary MinIO container, and Docker network in a `finally` cleanup path. BuildKit caches and the local result database/report are retained.

## Progressive capacity test

`scripts/bench_capacity.py` runs a separate mixed-workload capacity test against
one or more already-running service instances. It does not build, start, or
reconfigure the service. Use it after starting isolated instances with the
desired memory/CPU limits and storage backend. The test generator uses native
k6 when installed, otherwise it runs a pinned k6 image through Docker. Results
are written under the ignored `bench/results/capacity/` directory.

```bash
export IMAGE_API_KEY='your-test-key'
python3 scripts/bench_capacity.py \
  --base-urls http://127.0.0.1:3000 \
  --rates 10,50,100,250 \
  --ramp-seconds 30 \
  --hold-seconds 60 \
  --containers file-infrastructure-1 \
  --listen-ports 3000 \
  --config-label defaults \
  --config-snapshot /path/to/effective-limits.json
```

For a five-instance test, pass the five published service URLs and container
names. Requests are assigned evenly by virtual user; the script does not add a
load balancer or coordinate the service instances. Each instance must use a
unique persistent-storage namespace/bucket prefix, or an intentionally shared
backend if that is the deployment being evaluated.

```bash
python3 scripts/bench_capacity.py \
  --base-urls http://127.0.0.1:3001,http://127.0.0.1:3002,http://127.0.0.1:3003,http://127.0.0.1:3004,http://127.0.0.1:3005 \
  --rates 100,500,1000 \
  --containers file-infrastructure-1,file-infrastructure-2,file-infrastructure-3,file-infrastructure-4,file-infrastructure-5
```

To run ordered, concurrent request waves, `--exact-requests-per-method 500`
first creates 500 distinct seed resources with at most four uploads in
parallel. Only after every seed `POST` succeeds does the measured workload
start: 500 `PUT`s replace those resources, 500 additional create-only `POST`s
prepare more objects, 500 full `GET`s read the seeded resources, and 500 Range
`GET`s read those resources again. Each operation runs in its own 500-VU wave;
the default gap is 30 seconds (`--phase-gap-seconds`) so waves do not overlap.
The measured total is 2,000 requests, plus 500 seed uploads and cleanup. A
failed request does not stop later waves, so `503` and transport errors remain
visible. The seeded resources prevent missing-object `404`s from masking read
capacity. This tests configured admission limits under bursts; it does not
promise all requests will be admitted at once. The harness deletes the seed and
extra-POST resources after exact mode; use `--keep-data` only when you need to
inspect them afterward. Arrival-rate mode leaves uniquely named resources
under namespace `bench`, so run it against disposable storage or remove that
namespace after the test.

```bash
export IMAGE_API_KEY='your-test-key'
python3 scripts/bench_capacity.py \
  --base-urls http://127.0.0.1:3000 \
  --exact-requests-per-method 500 \
  --phase-gap-seconds 30 \
  --containers file-infrastructure-1 \
  --listen-ports 3000 \
  --config-label default-limits
```

The default workload is 10% create-only `POST`, 10% replacement `PUT`, 60%
full `GET`, and 20% `Range` `GET`. It records response latency and errors by
operation, the k6 summary (including actual requests, virtual users, and dropped
iterations), host architecture/CPU/memory, fixture hash, Git revision, optional
per-container CPU/memory/network/block-I/O samples, optional host-process CPU/RSS
samples (`--process-pids`), and established TCP socket samples for the listed
host ports (Linux `ss` or macOS `netstat`). Change the mix with
`--weight-post`, `--weight-put`, `--weight-get`, and `--weight-range`; the values
must total 100. Set `IMAGE_API_KEY` in the environment; the runner does not
accept it as a command-line argument, writes the key briefly to a mode-0600
temporary file for k6, and removes that file after the run. The key is never
written to result metadata or generator logs.

To stress an async image-job method with a concurrent submission wave, pass
`--async-mode post|put` and `--exact-async-requests N`. Async POST creates a
distinct target per VU. Async PUT first creates `N` replacement targets with
at most four synchronous POSTs in parallel. Each async VU submits one multipart
request, then polls its job status URL every two seconds until the job reaches
a terminal state. Run POST and PUT as separate commands so the submission
waves and completion times remain distinct. Async test data is not explicitly
deleted; use disposable storage or a container backed by `tmpfs`.

The same async methods can also use the progressive arrival-rate schedule by
omitting `--exact-async-requests`. This makes POST or PUT comparable with the
sync stress stages: each rate gets the same ramp and steady hold. Async PUT
pre-creates `--max-vus` targets in setup. Each virtual user waits for its job
to reach a terminal state before it starts another iteration, so this mode
measures end-to-end completed-job throughput and latency, not just how quickly
the API returns `202 Accepted`. The report separates submission responses,
status polls, job completion time, failures, and dropped iterations. A high
submission acceptance rate alone is not evidence of higher processing
capacity; compare completed jobs and backlog behavior too. Progressive async
resources remain in the disposable test storage.

```bash
export IMAGE_API_KEY='your-test-key'
python3 scripts/bench_capacity.py \
  --base-urls http://127.0.0.1:3000 \
  --async-mode post --rates 5,10,20 --ramp-seconds 10 --hold-seconds 60 \
  --preallocated-vus 32 --max-vus 64 \
  --containers file-infrastructure-1 --listen-ports 3000
python3 scripts/bench_capacity.py \
  --base-urls http://127.0.0.1:3000 \
  --async-mode put --rates 5,10,20 --ramp-seconds 10 --hold-seconds 60 \
  --preallocated-vus 32 --max-vus 64 \
  --containers file-infrastructure-1 --listen-ports 3000
```

```bash
export IMAGE_API_KEY='your-test-key'
python3 scripts/bench_capacity.py \
  --base-urls http://127.0.0.1:3000 \
  --async-mode post --exact-async-requests 500 \
  --containers file-infrastructure-1 --listen-ports 3000
python3 scripts/bench_capacity.py \
  --base-urls http://127.0.0.1:3000 \
  --async-mode put --exact-async-requests 500 \
  --containers file-infrastructure-1 --listen-ports 3000
```

Async metrics separate submission responses, job-status polls, completion time,
HTTP errors, and failed or timed-out jobs. `202 Accepted` means that the source
and durable job were recorded; it does not guarantee every request can be
admitted during a burst or that processing has completed.

For a native service process, pass its PID with `--process-pids`; for a
containerized service, pass its name/ID with `--containers`. The harness stores
time-stamped process RSS/CPU samples or Docker memory/CPU/network samples,
respectively.

The summary includes separate `capacity_requests_<operation>`,
`capacity_failures_<operation>`, `capacity_duration_<operation>`, and
`capacity_status_<operation>_<code>` metrics so status `0` transport errors can
be distinguished from HTTP responses such as `404`, `429`, or `503`.

The runner infers the multipart filename and media type from the fixture's
extension. Run the same exact-wave test once with the original PNG and once
with `TEST_IMAGE_ORIGINAL.webp` to compare a source conversion with the
already-WebP path. The fixture itself is local-only and ignored by Git; each
result records its byte length and SHA-256 so the two runs are identifiable.

Use `--config-snapshot` with a JSON object containing only non-secret effective
limits, for example:

```json
{
  "IMAGE_MAX_INPUT_BYTES": 15728640,
  "IMAGE_MAX_OUTPUT_BYTES": 102400,
  "IMAGE_OUTPUT_WIDTH": 1024,
  "IMAGE_OUTPUT_HEIGHT": 1024,
  "IMAGE_MAX_DECODE_ALLOCATION_BYTES": 268435456,
  "IMAGE_PROCESSING_MEMORY_BUDGET_BYTES": 1107296256,
  "IMAGE_MAX_CONCURRENCY": 2,
  "IMAGE_MAX_UPLOADS_IN_FLIGHT": 4,
  "IMAGE_MAX_DOWNLOADS_IN_FLIGHT": 64,
  "IMAGE_DOWNLOAD_STREAM_CHUNK_BYTES": 262144
}
```

The runner rejects snapshot keys that look like secrets, tokens, credentials,
or API keys. Confirm the values against the instance's actual environment before
the run; the service intentionally does not expose private configuration via an
HTTP endpoint. `config-label` is a short identifier such as `defaults`,
`1gb-low-memory`, or `larger-processing-budget`.

`--rates` means **target iterations started per second**, not simultaneous
users, open connections, or HTTP requests per second. One iteration performs
one HTTP request, but request duration determines how many VUs k6 needs to
maintain the arrival rate. VUs model active virtual clients executing the
scenario; keep-alive means they do not map one-to-one to TCP connections. The
result's k6 `http_reqs`, `vus`, `vus_max`, and `dropped_iterations` measure
request and VU behavior. `host-connections.json` samples established sockets on
the selected published ports, but is only a host-level snapshot and does not
identify individual clients. After load stops, the runner samples container
resources and readiness for 30 seconds by default; use `--recovery-seconds 0`
to disable this. The post-load samples make memory and service recovery visible
in the same run. If the generator cannot allocate enough VUs, the test reports
dropped iterations and did not achieve the target.
Do not describe a configured rate as a million simultaneous users. Increase
levels gradually, hold them long enough to expose memory growth, and stop when
latency, errors, dropped iterations, or host/container resource pressure reach
the agreed safety threshold. The harness supports progressive runs; it does not
promise that a million-request target is safe or reachable on a given host.

### Exploratory synchronous vs. asynchronous results

These are exploratory measurements from 2026-12-01, not a service capacity
guarantee. The tests ran with Docker Desktop on ARM64. The File Infrastructure
container was limited to 1 CPU and 512 MiB; MinIO ran separately. Rate limits
were disabled. Each test used target rates of 5, 10, and 20 iterations/s, with a
60-second hold at each rate. Async tests used at most 64 VUs and waited for
each submitted job to reach a terminal state before that VU started another
iteration.

| Fixture | Mode | Requests or completed jobs | Latency and outcome |
|---|---|---:|---|
| WebP, 22 KB | Sync mixed workload | 2,475 total; 286 POST and 255 PUT | No HTTP failures; POST p95 18.0 ms, PUT p95 18.7 ms. |
| WebP, 22 KB | Async POST | 2,466 jobs completed | All submissions returned `202`; submit p50 5.6 ms; job completion p50 2.007 s; 9 dropped iterations. |
| WebP, 22 KB | Async PUT | 2,466 jobs completed | All submissions returned `202`; submit p50 4.5 ms; job completion p50 2.007 s; 9 dropped iterations. |
| PNG, 1.66 MB | Sync mixed workload | 2,475 total; POST 213 succeeded/46 returned `503`, PUT 197 succeeded/47 returned `503` | Write p95: POST 1.44 s, PUT 1.41 s. |
| PNG, 1.66 MB | Async POST | 704 jobs completed | All submissions returned `202`; submit p50 9.7 ms; job completion p50 22.0 s; 1,771 dropped iterations. |
| PNG, 1.66 MB | Async PUT | 698 jobs completed | All submissions returned `202`; submit p50 9.6 ms; job completion p50 22.0 s; 1,776 dropped iterations. |

The comparison is not workload-equivalent: sync used the default mixed ratio
(10% POST, 10% PUT, 60% full GET, 20% Range GET), while each async run
submitted only one write method and polled its jobs. The PNG async runs also
reached the 64-VU generator limit and dropped many scheduled iterations, so
they did not achieve the offered 5/10/20 requests/s. File Infrastructure CPU was
around one full core during those PNG runs, while app memory stayed below 90
MiB. The results show that async returns an acceptance response before image
processing finishes; they do not show that async increases the processor's
capacity. For PNG, most time moved from the upload request into the queued job's
completion wait. The WebP completion measurements are rounded up by the
2-second job-status polling interval and should not be read as exact processing
time.

The first PNG async attempt used a 512 MiB MinIO tmpfs and MinIO returned
`507 Insufficient Storage`, which the service surfaced as `500`. That run was
excluded. The valid PNG async runs used a clean MinIO instance with a 3 GiB
tmpfs. Neither service nor MinIO was OOM-killed or restarted, and readiness
recovered after load. Raw run results and logs are local-only and are not
included in the repository.

Use these results to understand the observed behavior of this particular
container setup, not to predict another host's throughput. A stronger public
capacity comparison should repeat sync and async with equivalent write-only
workloads, the same fixture and storage limits, sufficient load-generator VUs,
and preferably a native Linux host.

### Concurrent follow-up: five instances, alternate limits, and slow clients

On 2026-12-02, three isolated MinIO-backed measurements ran concurrently.
Each measurement had a separate Docker network and MinIO container, so their
objects and storage limits were isolated.

The five-instance group used five File Infrastructure containers, each limited to
0.2 CPU and 100 MiB (500 MiB aggregate), with one MinIO container limited to
1 GiB and 512 MiB `tmpfs`. The fixture was the 22 KB WebP and the workload was
the default sync mix, including full GET, Range GET, POST, and PUT:

| Target rate stages | Requests completed | Outcome |
|---|---:|---|
| 5/10/20/40 RPS | 5,274 | No HTTP failures or dropped iterations; app-container peak memory ranged from 7.4 to 31 MiB; readiness stayed healthy through 60-second recovery. |
| 80/160/320 RPS | 39,600 | No HTTP failures or dropped iterations; POST p95 8.85 ms, PUT p95 9.23 ms; readiness stayed healthy through recovery. |
| 640 RPS | 47,942 | 105 HTTP `503` responses (87 POST, 18 PUT) and 58 dropped iterations; POST p95 68.4 ms, PUT p95 50.8 ms; no readiness failures or OOM. |
| 1,280 RPS | Ramp stopped early | Within the first 12 seconds, one app container reached 95 MiB of its 100 MiB limit and k6 reached 512 VUs. This was not a valid steady-state result. After stopping, readiness passed 100/100 checks over 60 seconds, but that container remained near 94 MiB. No OOM or restart occurred. |

For this 500 MiB/one-CPU approximation, 320 RPS was the highest tested
steady-stage without errors or dropped iterations. At 640 RPS, HTTP errors and
dropped iterations remained below 1% individually, but latency and CPU rose.
The 1,280 RPS ramp crossed the memory guard, so it was aborted before a
plateau. These values describe the container setup and the observed WebP mix
only.

The alternate-policy service used 0.5 CPU/512 MiB and MinIO with 1 GiB/512 MiB
`tmpfs`. Its limits were 2 MiB input, 50 KiB output, 512×512 maximum dimensions,
and one processing slot. Before load, a valid PNG exactly 2 MiB was accepted;
one byte over returned `413 Payload Too Large`. The processed object measured
50,792 bytes at 512×512, within the configured output bounds. Under the mixed
PNG workload at 5/10/20 RPS, it completed 2,474 requests, with 34 POST and 17
PUT `503` responses (2.06% combined); write p95 was 1.09 s for POST and 1.05 s
for PUT. Peak app memory was 91 MiB, readiness stayed healthy, and there was no
OOM or restart.

The slow-client service used the default 100 KiB output cap. Thirty-two clients
downloaded the same 101,420-byte image concurrently at 2 KiB/s; all 32 received
the complete image with HTTP `200` in about 49 seconds. Another 32 clients
started the same GET and disconnected after one second; each had received
1,024 of 101,420 bytes when curl timed out, while the HTTP response had already
started with `200`. Peak sampled app memory was 6.03 MiB; readiness did not fail.
This confirms the stream remained bounded for this test, but does not establish
a universal memory bound for every backend or chunk configuration.

Raw run metadata, resource samples, logs, and the recovery watch are local-only
and are not included in the repository. The 1,280 RPS run was intentionally
interrupted and has no completed k6 summary; only its ramp log, sampled
resources, and post-load readiness watch should be used as evidence.

The existing Rust suite pins the current defaults used in capacity planning and
checks core limit-validation behavior. Run the focused runner tests and config
test before comparing deployments:

```bash
python3 -m unittest scripts/test_bench_capacity.py
cargo test -p file-core capacity_sensitive_processing_and_transfer_defaults_are_explicit --all-features --locked
```

These checks verify the documented default values, not a particular host's
available memory or a service's effective environment. Keep the configuration
snapshot and deployment resource limits with each result so alternative
profiles can be compared without changing defaults mid-run.

## Prepare a native Linux/amd64 host

On Ubuntu or Debian, run the preparation script against `develop`. It checks
Git, Python 3.10+, Docker, and Buildx; clones the selected branch; pulls the
Rust, Distroless, k6, and MinIO images; and builds the release image once to
warm the Docker/BuildKit cache. It does not install or change the host's Docker
engine.

```bash
FIXTURE_PATH=/path/to/TEST_IMAGE_ORIGINAL.png bash scripts/prepare_benchmark_host.sh
```

`TEST_IMAGE_ORIGINAL.png` is intentionally excluded from Git, so provide it
from the host or copy it into the checkout after cloning. The script defaults
to `develop`. Override `BRANCH`, `REPO_URL`, or `WORK_DIR` when needed.
