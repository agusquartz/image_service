import http from "k6/http";
import { check, sleep } from "k6";
import { Counter, Trend } from "k6/metrics";

const requests = new Counter("capacity_requests");
const failures = new Counter("capacity_failures");
const durationByOperation = new Trend("capacity_request_duration", true);
const asyncJobCompletion = new Trend("capacity_async_job_completion", true);
const operationNames = ["post_create", "post_extra", "put_replace", "get_full", "get_range", "async_post", "async_put", "job_poll"];
const operationMetrics = Object.fromEntries(operationNames.map((operation) => [operation, {
  requests: new Counter(`capacity_requests_${operation}`),
  failures: new Counter(`capacity_failures_${operation}`),
  duration: new Trend(`capacity_duration_${operation}`, true),
  statuses: Object.fromEntries(["0", "200", "201", "202", "206", "400", "401", "403", "404", "408", "409", "412", "413", "415", "422", "429", "500", "501", "502", "503", "504", "other"]
    .map((status) => [status, new Counter(`capacity_status_${operation}_${status}`)])),
}]));
const baseUrls = (__ENV.BASE_URLS || "").split(",").filter(Boolean);
const rates = (__ENV.RATES || "").split(",").map(Number).filter(Number.isFinite);
const rampSeconds = Number(__ENV.RAMP_SECONDS || 30);
const holdSeconds = Number(__ENV.HOLD_SECONDS || 60);
const preAllocatedVUs = Number(__ENV.PREALLOCATED_VUS || 32);
const maxVUs = Number(__ENV.MAX_VUS || 512);
const exactRequestsPerMethod = Number(__ENV.EXACT_REQUESTS_PER_METHOD || 0);
const phaseGapSeconds = Number(__ENV.PHASE_GAP_SECONDS || 30);
const asyncMode = __ENV.ASYNC_MODE || "";
const exactAsyncRequests = Number(__ENV.EXACT_ASYNC_REQUESTS || 0);
const progressiveAsync = asyncMode !== "" && exactAsyncRequests === 0;
const keepData = (__ENV.KEEP_DATA || "false").toLowerCase() === "true";
const runId = (__ENV.RUN_ID || "capacity").replace(/[^a-zA-Z0-9-]/g, "").slice(0, 16);
const weights = {
  post_create: Number(__ENV.WEIGHT_POST || 10),
  put_replace: Number(__ENV.WEIGHT_PUT || 10),
  get_full: Number(__ENV.WEIGHT_GET || 60),
  get_range: Number(__ENV.WEIGHT_RANGE || 20),
};
const weightTotal = Object.values(weights).reduce((sum, value) => sum + value, 0);

if (baseUrls.length === 0) {
  throw new Error("BASE_URLS must contain one or more comma-separated service URLs");
}
if (rates.length === 0 || rates.some((rate) => rate < 1 || !Number.isInteger(rate))) {
  throw new Error("RATES must contain positive integer iteration rates per second");
}
if (weightTotal !== 100 || Object.values(weights).some((weight) => weight < 0)) {
  throw new Error("Workload weights must be non-negative integers totaling 100");
}
if (rampSeconds < 1 || holdSeconds < 1 || preAllocatedVUs < 1 || maxVUs < preAllocatedVUs
    || exactRequestsPerMethod < 0 || !Number.isInteger(exactRequestsPerMethod)
    || phaseGapSeconds < 10 || !Number.isInteger(phaseGapSeconds)
    || exactAsyncRequests < 0 || !Number.isInteger(exactAsyncRequests)
    || (asyncMode !== "" && asyncMode !== "post" && asyncMode !== "put")
    || (exactAsyncRequests > 0 && asyncMode === "")
    || ((exactRequestsPerMethod > 0) && (asyncMode !== "" || exactAsyncRequests > 0))) {
  throw new Error("Invalid ramp, hold, or VU settings");
}

const stages = [];
for (const rate of rates) {
  stages.push({ duration: `${rampSeconds}s`, target: rate });
  stages.push({ duration: `${holdSeconds}s`, target: rate });
}
stages.push({ duration: "10s", target: 0 });

const scenarios = exactAsyncRequests > 0
  ? {
      exact_async_jobs: {
        executor: "per-vu-iterations",
        vus: exactAsyncRequests,
        iterations: 1,
        maxDuration: "10m",
        gracefulStop: "30s",
        exec: "asyncWave",
      },
    }
  : progressiveAsync
  ? {
      async_capacity: {
        executor: "ramping-arrival-rate",
        startRate: rates[0],
        timeUnit: "1s",
        preAllocatedVUs,
        maxVUs,
        stages,
        gracefulStop: "30s",
        exec: "asyncWave",
      },
    }
  : exactRequestsPerMethod > 0
  ? {
      put_wave: {
        executor: "per-vu-iterations",
        vus: exactRequestsPerMethod,
        iterations: 1,
        startTime: "0s",
        maxDuration: `${phaseGapSeconds - 1}s`,
        gracefulStop: "1s",
        exec: "putWave",
      },
      extra_post_wave: {
        executor: "per-vu-iterations",
        vus: exactRequestsPerMethod,
        iterations: 1,
        startTime: `${phaseGapSeconds}s`,
        maxDuration: `${phaseGapSeconds - 1}s`,
        gracefulStop: "1s",
        exec: "extraPostWave",
      },
      full_get_wave: {
        executor: "per-vu-iterations",
        vus: exactRequestsPerMethod,
        iterations: 1,
        startTime: `${phaseGapSeconds * 2}s`,
        maxDuration: `${phaseGapSeconds - 1}s`,
        gracefulStop: "1s",
        exec: "fullGetWave",
      },
      range_get_wave: {
        executor: "per-vu-iterations",
        vus: exactRequestsPerMethod,
        iterations: 1,
        startTime: `${phaseGapSeconds * 3}s`,
        maxDuration: `${phaseGapSeconds - 1}s`,
        gracefulStop: "1s",
        exec: "rangeGetWave",
      },
    }
  : {
      mixed_capacity: {
        executor: "ramping-arrival-rate",
        startRate: rates[0],
        timeUnit: "1s",
        preAllocatedVUs,
        maxVUs,
        stages,
        gracefulStop: "30s",
      },
    };

export const options = {
  discardResponseBodies: asyncMode === "",
  batch: 4,
  batchPerHost: 4,
  setupTimeout: "10m",
  scenarios,
  summaryTrendStats: ["avg", "med", "p(90)", "p(95)", "p(99)", "max"],
};

const image = open(__ENV.FIXTURE_PATH || "/fixture.png", "b");
const apiKey = open(__ENV.API_KEY_FILE || "/run/secrets/image_api_key").trim();
const headers = { Authorization: `Bearer ${apiKey}` };
const fixtureFilename = __ENV.FIXTURE_FILENAME || "fixture.png";
const fixtureContentType = __ENV.FIXTURE_CONTENT_TYPE || "image/png";
let resourceSequence = 0;
let currentUrl = null;
let currentEtag = null;

function record(response, operation, expectedStatuses) {
  const tags = { operation };
  requests.add(1, tags);
  durationByOperation.add(response.timings.duration, tags);
  const metrics = operationMetrics[operation];
  metrics.requests.add(1);
  metrics.duration.add(response.timings.duration);
  const statusValue = String(response.status);
  const statusKey = Object.prototype.hasOwnProperty.call(metrics.statuses, statusValue) ? statusValue : "other";
  metrics.statuses[statusKey].add(1);
  const accepted = expectedStatuses.includes(response.status);
  if (!accepted) {
    failures.add(1, { operation, status: String(response.status) });
    metrics.failures.add(1);
  }
  check(response, { [`${operation} accepted`]: () => accepted });
  const etag = response.headers.ETag || response.headers.Etag;
  if (etag) currentEtag = etag;
}

function createImage(operation = "post_create", resourceOverride = null) {
  const baseUrl = baseUrls[(__VU - 1) % baseUrls.length];
  const resource = resourceOverride || `b-${runId}-${__VU}-${resourceSequence++}`;
  const url = `${baseUrl}/api/images/bench/${resource}/1`;
  const response = http.post(
    url,
    { image: http.file(image, fixtureFilename, fixtureContentType) },
    { headers, tags: { operation, app: String((__VU - 1) % baseUrls.length) } },
  );
  record(response, operation, [201]);
  if (response.status === 201 || exactRequestsPerMethod > 0) currentUrl = url;
}

function replaceImage(targetUrl = currentUrl) {
  const response = http.put(
    targetUrl,
    { image: http.file(image, fixtureFilename, fixtureContentType) },
    { headers, tags: { operation: "put_replace", app: String((__VU - 1) % baseUrls.length) } },
  );
  record(response, "put_replace", [200]);
}

function fetchImage(range, targetUrl = currentUrl) {
  const operation = range ? "get_range" : "get_full";
  const requestHeaders = { ...headers };
  if (range) {
    requestHeaders.Range = "bytes=0-4095";
    if (currentEtag) requestHeaders["If-Range"] = currentEtag;
  }
  const response = http.get(targetUrl, {
    headers: requestHeaders,
    tags: { operation, app: String((__VU - 1) % baseUrls.length) },
  });
  record(response, operation, range ? [200, 206] : [200]);
}

export function setup() {
  const asyncPutTargets = asyncMode === "put"
    ? exactAsyncRequests > 0 ? exactAsyncRequests : maxVUs
    : 0;
  const seedCount = exactRequestsPerMethod > 0
    ? exactRequestsPerMethod
    : asyncPutTargets;
  if (seedCount <= 0) return null;

  const seedUrls = [];
  for (let offset = 0; offset < seedCount; offset += 4) {
    const batch = [];
    const count = Math.min(4, seedCount - offset);
    for (let index = 0; index < count; index += 1) {
      const seedIndex = offset + index;
      const baseUrl = baseUrls[seedIndex % baseUrls.length];
      const resource = `b-${runId}-seed-${seedIndex}`;
      const url = `${baseUrl}/api/images/bench/${resource}/1`;
      seedUrls.push(url);
      batch.push([
        "POST",
        url,
        { image: http.file(image, fixtureFilename, fixtureContentType) },
        { headers, tags: { operation: "setup_seed" } },
      ]);
    }
    const responses = http.batch(batch);
    for (let index = 0; index < responses.length; index += 1) {
      if (responses[index].status !== 201) {
        throw new Error(`Seed upload ${offset + index} failed with HTTP ${responses[index].status}`);
      }
    }
  }
  return { seedUrls };
}

export function teardown(data) {
  if (exactRequestsPerMethod <= 0 || keepData || !data?.seedUrls) return;
  const resources = [...data.seedUrls];
  for (let index = 0; index < exactRequestsPerMethod; index += 1) {
    const baseUrl = baseUrls[index % baseUrls.length];
    const resource = `b-${runId}-extra-${index}`;
    resources.push(`${baseUrl}/api/images/bench/${resource}/1`);
  }
  for (const imageUrl of resources) {
    const resourceUrl = imageUrl.slice(0, imageUrl.lastIndexOf("/"));
    http.del(resourceUrl, null, { headers, tags: { operation: "cleanup" } });
  }
}

export function asyncWave(data) {
  const index = exactAsyncRequests > 0
    ? (__VU - 1) % exactAsyncRequests
    : __VU - 1;
  const baseUrl = baseUrls[index % baseUrls.length];
  const isPost = asyncMode === "post";
  const resource = isPost
    ? `b-${runId}-async-post-${exactAsyncRequests > 0 ? index : `${__VU}-${__ITER}`}`
    : `b-${runId}-seed-${index}`;
  const url = `${baseUrl}/api/image-jobs/bench/${resource}/1`;
  const operation = isPost ? "async_post" : "async_put";
  const startedAt = Date.now();
  const response = http.request(
    isPost ? "POST" : "PUT",
    url,
    { image: http.file(image, fixtureFilename, fixtureContentType) },
    { headers, tags: { operation, app: String(index % baseUrls.length) } },
  );
  record(response, operation, [202]);
  if (response.status !== 202) return;

  let accepted;
  try {
    accepted = JSON.parse(response.body);
  } catch (_error) {
    failures.add(1, { operation, status: "invalid_job_response" });
    operationMetrics[operation].failures.add(1);
    return;
  }

  const statusUrl = accepted.status_url.startsWith("http")
    ? accepted.status_url
    : `${baseUrl}${accepted.status_url}`;
  for (let attempt = 0; attempt < 180; attempt += 1) {
    sleep(2);
    const statusResponse = http.get(statusUrl, {
      headers,
      tags: { operation: "job_poll", app: String(index % baseUrls.length) },
    });
    record(statusResponse, "job_poll", [200]);
    if (statusResponse.status !== 200) continue;

    let job;
    try {
      job = JSON.parse(statusResponse.body);
    } catch (_error) {
      failures.add(1, { operation: "job_poll", status: "invalid_job_response" });
      operationMetrics.job_poll.failures.add(1);
      return;
    }
    if (["queued", "processing", "retry_wait"].includes(job.status)) continue;

    asyncJobCompletion.add(Date.now() - startedAt, { operation });
    check(job, { [`${operation} job succeeded`]: () => job.status === "succeeded" });
    if (job.status !== "succeeded") {
      failures.add(1, { operation, status: `job_${job.status}` });
      operationMetrics[operation].failures.add(1);
    }
    return;
  }

  asyncJobCompletion.add(Date.now() - startedAt, { operation });
  failures.add(1, { operation, status: "job_timeout" });
  operationMetrics[operation].failures.add(1);
}

function seededUrl(data) {
  return data.seedUrls[(__VU - 1) % data.seedUrls.length];
}

export function putWave(data) {
  replaceImage(seededUrl(data));
}

export function extraPostWave() {
  const index = (__VU - 1) % exactRequestsPerMethod;
  createImage("post_extra", `b-${runId}-extra-${index}`);
}

export function fullGetWave(data) {
  fetchImage(false, seededUrl(data));
}

export function rangeGetWave(data) {
  fetchImage(true, seededUrl(data));
}

export default function (data) {
  if (exactRequestsPerMethod > 0) {
    return;
  }

  if (!currentUrl) {
    createImage();
    return;
  }

  const choice = Math.random() * 100;
  if (choice < weights.post_create) {
    createImage();
  } else if (choice < weights.post_create + weights.put_replace) {
    replaceImage();
  } else if (choice < weights.post_create + weights.put_replace + weights.get_range) {
    fetchImage(true);
  } else {
    fetchImage(false);
  }
}

export function handleSummary(data) {
  const path = __ENV.SUMMARY_PATH || "/summary.json";
  return { [path]: JSON.stringify(data, null, 2) };
}
