#!/usr/bin/env bash
set -Eeuo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_dir="$(cd -- "$script_dir/.." && pwd)"
image_name="${1:-file-infrastructure:phase1}"
image_file="${2:-$repo_dir/TEST_IMAGE_ORIGINAL.png}"

if ! command -v docker >/dev/null 2>&1; then
    echo "docker is required" >&2
    exit 1
fi

if ! command -v curl >/dev/null 2>&1; then
    echo "curl is required" >&2
    exit 1
fi

if ! command -v python3 >/dev/null 2>&1; then
    echo "python3 is required" >&2
    exit 1
fi

tmp_dir="$(mktemp -d)"
container_id=""
storage_volume=""
api_key="smoke-test-api-key"
read_auth_policy="required"
metrics_auth_required=true

cleanup() {
    if [[ -n "$container_id" ]]; then
        docker rm --force "$container_id" >/dev/null 2>&1 || true
    fi
    if [[ -n "$storage_volume" ]]; then
        docker volume rm "$storage_volume" >/dev/null 2>&1 || true
    fi
    rm -rf "$tmp_dir"
}
trap cleanup EXIT

if [[ ! -f "$image_file" ]]; then
    if [[ "$image_file" != "$repo_dir/TEST_IMAGE_ORIGINAL.png" ]]; then
        echo "Test image not found: $image_file" >&2
        echo "Pass the path to a local PNG/JPEG with: $0 [image-name] /path/to/image" >&2
        exit 1
    fi
    image_file="$tmp_dir/smoke-fixture.png"
    python3 "$script_dir/create_smoke_fixture.py" "$image_file"
    echo "Generated a temporary smoke-test image fixture."
fi

# Keep race and graceful-shutdown uploads in flight independently of the
# caller's chosen fixture size.
race_image_file="$tmp_dir/race-upload.png"
python3 "$script_dir/create_smoke_fixture.py" "$race_image_file" 768 512

fail() {
    echo "FAIL: $*" >&2
    if [[ -n "$container_id" ]]; then
        docker logs "$container_id" >&2 || true
    fi
    exit 1
}

request_status() {
    local output_file="$1"
    shift
    curl --silent --show-error --output "$output_file" --write-out '%{http_code}' "$@"
}

request_status_with_headers() {
    local output_file="$1"
    local headers_file="$2"
    shift 2
    curl --silent --show-error --output "$output_file" --dump-header "$headers_file" --write-out '%{http_code}' "$@"
}

expect_status() {
    local expected="$1"
    local output_file="$2"
    shift 2
    local actual
    actual="$(request_status "$output_file" "$@")" || fail "request failed: $*"
    if [[ "$actual" != "$expected" ]]; then
        fail "expected HTTP $expected, got HTTP $actual for: $* (body: $(cat "$output_file" 2>/dev/null || true))"
    fi
}

expect_read_status() {
    local expected="$1"
    local output_file="$2"
    shift 2
    if [[ "$read_auth_policy" == "required" ]]; then
        expect_status "$expected" "$output_file" "$@" -H "Authorization: Bearer $api_key"
    else
        expect_status "$expected" "$output_file" "$@"
    fi
}

wait_for_image_job() {
    local job_id="$1"
    local output_file="$2"
    local status
    for _ in $(seq 1 100); do
        status="$(curl --silent --show-error --output "$output_file" --write-out '%{http_code}' \
            -H "Authorization: Bearer $api_key" "$base_url/api/image-jobs/$job_id")"
        [[ "$status" == 200 ]] || fail "image job status returned HTTP $status"
        if python3 - "$output_file" <<'PY'
import json
import sys
with open(sys.argv[1], encoding="utf-8") as f:
    value = json.load(f)
sys.exit(0 if value["status"] in ("succeeded", "failed", "cancelled", "superseded") else 1)
PY
        then
            return
        fi
        sleep 0.2
    done
    fail "image job did not reach a terminal state"
}

start_service() {
    local auth_mode="$1"
    read_auth_policy="required"
    metrics_auth_required=true
    local -a args=(docker run --detach --rm --read-only)
    if [[ "$auth_mode" == "max-slots" ]]; then
        storage_volume="file-infrastructure-smoke-$$-$RANDOM"
        docker volume create --driver local \
            --opt type=tmpfs --opt device=tmpfs \
            --opt o=rw,nosuid,size=64m,uid=65532,gid=65532,mode=0755 \
            "$storage_volume" >/dev/null
        args+=(--mount "type=volume,source=$storage_volume,target=/tmp/image-storage")
    else
        args+=(--tmpfs /tmp/image-storage:rw,nosuid,size=64m,uid=65532,gid=65532,mode=0755)
    fi
    args+=(
        --publish 127.0.0.1::3000
        --env IMAGE_BIND=0.0.0.0:3000
        --env IMAGE_STORAGE_SCHEME=fs
        --env IMAGE_STORAGE_ROOT=/tmp/image-storage
        --env IMAGE_STORAGE_ATOMIC_WRITE_DIR=/tmp/image-storage/.tmp
        # Force synchronous POST/PUT uploads through the spill-to-staging path.
        --env "IMAGE_UPLOAD_MEMORY_THRESHOLD_BYTES=${IMAGE_UPLOAD_MEMORY_THRESHOLD_BYTES:-1}"
    )

    case "$auth_mode" in
        none)
            args+=(--env IMAGE_READ_AUTH=none --env IMAGE_WRITE_AUTH=none)
            read_auth_policy="none"
            ;;
        public-read)
            args+=(--env IMAGE_API_KEY="$api_key" --env IMAGE_READ_AUTH=none --env IMAGE_WRITE_AUTH=required --env IMAGE_METRICS_ENABLED=true)
            read_auth_policy="none"
            ;;
        private-read-public-write)
            args+=(--env IMAGE_API_KEY="$api_key" --env IMAGE_READ_AUTH=required --env IMAGE_WRITE_AUTH=none --env IMAGE_METRICS_ENABLED=true)
            ;;
        rate-limit)
            args+=(--env IMAGE_API_KEY="$api_key" --env IMAGE_RATE_LIMIT_READ_REQUESTS=4 --env IMAGE_RATE_LIMIT_WRITE_REQUESTS=1 --env IMAGE_RATE_LIMIT_WINDOW_SECONDS=60)
            ;;
        metrics-public)
            args+=(--env IMAGE_READ_AUTH=none --env IMAGE_WRITE_AUTH=none --env IMAGE_METRICS_ENABLED=true --env IMAGE_METRICS_AUTH=false)
            read_auth_policy="none"
            metrics_auth_required=false
            ;;
        storage-audit)
            args+=(--env IMAGE_API_KEY="$api_key" --env IMAGE_STORAGE_USAGE_ENABLED=true --env IMAGE_BACKGROUND_IDLE_SECONDS=0)
            ;;
        *) args+=(--env IMAGE_API_KEY="$api_key" --env IMAGE_METRICS_ENABLED=true) ;;
    esac

    case "$auth_mode" in
        default|public-read|private-read-public-write|none|rate-limit|metrics-public|storage-audit) ;;
        dimensions) args+=(--env IMAGE_OUTPUT_WIDTH=64 --env IMAGE_OUTPUT_HEIGHT=64) ;;
        profiles)
            args+=(
                --env IMAGE_OUTPUT_WIDTH=64 --env IMAGE_OUTPUT_HEIGHT=64
                --env IMAGE_MAX_INPUT_BYTES=1048576
                --env 'IMAGE_PROCESSING_PROFILES={"compact":{"max_input_bytes":4194304,"max_output_bytes":51200},"avatar":{"max_output_bytes":25600,"output_width":32,"output_height":32}}'
                --env 'IMAGE_NAMESPACE_PROFILES={"products":"compact","avatars":"avatar"}'
            )
            ;;
        max-slots) args+=(--env IMAGE_MAX_SLOTS=2) ;;
        input-limit) args+=(--env IMAGE_MAX_INPUT_BYTES=1024) ;;
        output-limit) args+=(--env IMAGE_MAX_OUTPUT_BYTES=1) ;;
        *) fail "unknown auth mode: $auth_mode" ;;
    esac

    container_id="$("${args[@]}" "$image_name")" || fail "could not start container in $auth_mode mode"
    local host_port
    host_port="$(docker port "$container_id" 3000/tcp | awk -F: 'NR == 1 {print $NF}')"
    [[ -n "$host_port" ]] || fail "could not determine the published port"
    base_url="http://127.0.0.1:$host_port"

    for _ in $(seq 1 50); do
        if curl --silent --output /dev/null "$base_url/health"; then
            return
        fi
        sleep 0.2
    done
    fail "service did not become healthy in $auth_mode mode"
}

stop_service() {
    docker rm --force "$container_id" >/dev/null
    container_id=""
    if [[ -n "$storage_volume" ]]; then
        docker volume rm "$storage_volume" >/dev/null
        storage_volume=""
    fi
}

test_mode() {
    local auth_mode="$1"
    local max_creatable_slot=5
    [[ "$auth_mode" == "max-slots" ]] && max_creatable_slot=2
    local over_limit_slot=$((max_creatable_slot + 1))
    local upload_file="$image_file"
    if [[ "$auth_mode" == "profiles" ]]; then
        upload_file="$tmp_dir/profile-large.png"
        python3 - "$upload_file" <<'PY'
import random
import struct
import sys
import zlib

def chunk(kind, data):
    checksum = zlib.crc32(kind + data) & 0xFFFFFFFF
    return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", checksum)

width = height = 1024
rng = random.Random(2026)
pixels = b"".join(bytes((0,)) + rng.randbytes(width * 3) for _ in range(height))
png = bytes((137, 80, 78, 71, 13, 10, 26, 10))
png += chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0))
png += chunk(b"IDAT", zlib.compress(pixels))
png += chunk(b"IEND", b"")
with open(sys.argv[1], "wb") as image_file:
    image_file.write(png)
PY
    fi
    start_service "$auth_mode"
    local resource="smoke-${auth_mode}"
    local route="$base_url/api/images/products/$resource"
    local image_route="$route/1"

    if [[ "$auth_mode" == "input-limit" ]]; then
        expect_status 413 "$tmp_dir/input-too-large" \
            --request POST --form "image=@$image_file" -H "Authorization: Bearer $api_key" "$image_route"
        stop_service
        echo "PASS: IMAGE_MAX_INPUT_BYTES rejects oversized uploads"
        return
    fi
    if [[ "$auth_mode" == "output-limit" ]]; then
        expect_status 422 "$tmp_dir/output-too-large" \
            --request POST --form "image=@$image_file" -H "Authorization: Bearer $api_key" "$image_route"
        stop_service
        echo "PASS: IMAGE_MAX_OUTPUT_BYTES rejects output that cannot fit"
        return
    fi
    if [[ "$auth_mode" == "storage-audit" ]]; then
        local audit_route="$base_url/api/storage/audits"
        expect_status 401 "$tmp_dir/audit-unauthorized" --header 'Content-Type: application/json' --data '{}' "$audit_route"
        expect_status 201 "$tmp_dir/audit-fixture" --request POST --form "image=@$image_file" \
            -H "Authorization: Bearer $api_key" "$base_url/api/images/products/audit-fixture/1"
        expect_status 202 "$tmp_dir/audit-reconcile" --request POST -H "Authorization: Bearer $api_key" \
            "$base_url/api/storage/reconcile"
        local inventory_ready=false
        for _ in $(seq 1 100); do
            status="$(curl --silent --show-error --output "$tmp_dir/audit-usage.json" --write-out '%{http_code}' \
                -H "Authorization: Bearer $api_key" "$base_url/api/storage/usage?namespace=products&resource_id=audit-fixture")"
            if [[ "$status" == 200 ]] && python3 - "$tmp_dir/audit-usage.json" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as f:
    value = json.load(f)
sys.exit(0 if value["scan_status"] == "complete" and value["object_count"] == 1 else 1)
PY
            then
                inventory_ready=true
                break
            fi
            sleep 0.2
        done
        [[ "$inventory_ready" == true ]] || fail "LocalFS reconciliation did not index the audit fixture"

        local views_route="$base_url/api/storage/views"
        local image_route="$base_url/api/images/products/audit-fixture/1"
        expect_status 401 "$tmp_dir/views-unauthorized" "$views_route?namespace=products&resource_id=audit-fixture"
        expect_status 200 "$tmp_dir/views-full-get" -H "Authorization: Bearer $api_key" "$image_route"
        expect_status 206 "$tmp_dir/views-range-get" -H "Authorization: Bearer $api_key" \
            -H 'Range: bytes=0-9' "$image_route"
        expect_status 200 "$tmp_dir/views-head" --head -H "Authorization: Bearer $api_key" "$image_route"
        local views_ready=false
        for _ in $(seq 1 100); do
            status="$(curl --silent --show-error --output "$tmp_dir/views.json" --write-out '%{http_code}' \
                -H "Authorization: Bearer $api_key" \
                "$views_route?processor=image&namespace=products&resource_id=audit-fixture&slot=1")"
            if [[ "$status" == 200 ]] && python3 - "$tmp_dir/views.json" <<'PY'
import json, sys
with open(sys.argv[1], encoding="utf-8") as f:
    value = json.load(f)
sys.exit(0 if value["full_gets"] == 1 and value["range_gets"] == 1
         and value["not_modified_gets"] == 0 and value["counts_are_approximate"]
         and value["scope"]["processor"] == "image"
         and value["dropped_events_since_startup"] == 0 else 1)
PY
            then
                views_ready=true
                break
            fi
            sleep 0.1
        done
        [[ "$views_ready" == true ]] || fail "view counts did not distinguish full GET, Range GET, and HEAD"
        expect_status 200 "$tmp_dir/views-video-scope" \
            -H "Authorization: Bearer $api_key" \
            "$views_route?processor=video&namespace=products&resource_id=audit-fixture"
        python3 - "$tmp_dir/views-video-scope" <<'PY' || fail "view query did not accept a future processor scope"
import json, sys
with open(sys.argv[1], encoding="utf-8") as f:
    value = json.load(f)
assert value["scope"]["processor"] == "video", value
assert value["total_get_requests"] == 0, value
PY
        expect_status 400 "$tmp_dir/views-invalid-processor" \
            -H "Authorization: Bearer $api_key" \
            "$views_route?processor=Video&namespace=products"
        expect_status 200 "$tmp_dir/views-put-replacement" --request PUT --form "image=@$image_file" \
            -H "Authorization: Bearer $api_key" "$image_route"
        expect_status 200 "$tmp_dir/views-after-put" -H "Authorization: Bearer $api_key" \
            "$views_route?processor=image&namespace=products&resource_id=audit-fixture&slot=1"
        python3 - "$tmp_dir/views-after-put" <<'PY' || fail "PUT reset accumulated image view counts"
import json, sys
with open(sys.argv[1], encoding="utf-8") as f:
    value = json.load(f)
assert value["full_gets"] == 1 and value["range_gets"] == 1, value
PY

        # The mutation journal must keep the completed dashboard snapshot in
        # sync with writes without waiting for another full reconciliation.
        expect_status 204 "$tmp_dir/audit-live-delete" --request DELETE \
            -H "Authorization: Bearer $api_key" "$base_url/api/images/products/audit-fixture/1"
        expect_status 200 "$tmp_dir/audit-live-views-delete" \
            -H "Authorization: Bearer $api_key" "$views_route?processor=image&namespace=products&resource_id=audit-fixture"
        python3 - "$tmp_dir/audit-live-views-delete" <<'PY' || fail "DELETE did not reset the image view counters"
import json, sys
with open(sys.argv[1], encoding="utf-8") as f:
    value = json.load(f)
assert value["total_get_requests"] == 0, value
PY
        expect_status 200 "$tmp_dir/audit-live-usage-delete" \
            -H "Authorization: Bearer $api_key" "$base_url/api/storage/usage?namespace=products&resource_id=audit-fixture"
        python3 - "$tmp_dir/audit-live-usage-delete" <<'PY' || fail "LocalFS DELETE did not immediately update usage totals"
import json, sys
with open(sys.argv[1], encoding="utf-8") as f:
    value = json.load(f)
assert value["object_count"] == 0 and value["total_bytes"] == 0, value
PY
        expect_status 201 "$tmp_dir/audit-live-post" --request POST --form "image=@$image_file" \
            -H "Authorization: Bearer $api_key" "$base_url/api/images/products/audit-fixture/1"
        expect_status 200 "$tmp_dir/audit-live-views-post" \
            -H "Authorization: Bearer $api_key" "$views_route?processor=image&namespace=products&resource_id=audit-fixture"
        python3 - "$tmp_dir/audit-live-views-post" <<'PY' || fail "recreated image did not start with fresh view counters"
import json, sys
with open(sys.argv[1], encoding="utf-8") as f:
    value = json.load(f)
assert value["total_get_requests"] == 0, value
PY
        expect_status 200 "$tmp_dir/audit-live-usage-post" \
            -H "Authorization: Bearer $api_key" "$base_url/api/storage/usage?namespace=products&resource_id=audit-fixture"
        python3 - "$tmp_dir/audit-live-usage-post" <<'PY' || fail "LocalFS POST did not immediately update usage totals"
import json, sys
with open(sys.argv[1], encoding="utf-8") as f:
    value = json.load(f)
assert value["object_count"] == 1 and value["total_bytes"] > 0, value
PY
        status="$(request_status_with_headers "$tmp_dir/audit-created" "$tmp_dir/audit-created.headers" \
            --header 'Content-Type: application/json' --data '{"namespace":"products","resource_id":"audit-fixture"}' \
            -H "Authorization: Bearer $api_key" "$audit_route")"
        [[ "$status" == 202 ]] || fail "LocalFS policy audit creation returned HTTP $status"
        grep -qi '^Cache-Control: no-store' "$tmp_dir/audit-created.headers" || fail "policy audit response did not disable caching"
        local audit_id
        audit_id="$(python3 - "$tmp_dir/audit-created" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as f:
    print(json.load(f)["audit_id"])
PY
)"
        local audit_ready=false
        for _ in $(seq 1 100); do
            status="$(request_status_with_headers "$tmp_dir/audit-status" "$tmp_dir/audit-status.headers" \
                -H "Authorization: Bearer $api_key" "$base_url/api/storage/audits/$audit_id")"
            [[ "$status" == 200 ]] || fail "LocalFS audit status returned HTTP $status"
            if python3 - "$tmp_dir/audit-status" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as f:
    value = json.load(f)
sys.exit(0 if value["status"] == "complete" else 1)
PY
            then
                audit_ready=true
                break
            fi
            sleep 0.2
        done
        [[ "$audit_ready" == true ]] || fail "LocalFS policy audit did not complete"
        grep -qi '^Cache-Control: no-store' "$tmp_dir/audit-status.headers" || fail "audit status response did not disable caching"
        python3 - "$tmp_dir/audit-status" <<'PY' || fail "LocalFS policy audit did not report the compliant fixture"
import json
import sys

with open(sys.argv[1], encoding="utf-8") as f:
    value = json.load(f)
assert value["inspected"] == 1 and value["compliant"] == 1 and value["violations"] == 0, value
PY
        expect_status 200 "$tmp_dir/audit-findings" -H "Authorization: Bearer $api_key" \
            "$base_url/api/storage/audits/$audit_id/findings?limit=1"
        python3 - "$tmp_dir/audit-findings" <<'PY' || fail "compliant LocalFS audit unexpectedly returned findings"
import json
import sys

with open(sys.argv[1], encoding="utf-8") as f:
    assert json.load(f)["findings"] == []
PY
        stop_service
        echo "PASS: authenticated LocalFS inventory and compliant durable policy audit"
        return
    fi

    expect_status 204 "$tmp_dir/health" "$base_url/health"
    expect_status 204 "$tmp_dir/health-live" "$base_url/health/live"
    expect_status 204 "$tmp_dir/health-ready" "$base_url/health/ready"
    if [[ "$metrics_auth_required" == "true" ]]; then
        expect_status 401 "$tmp_dir/unauthorized-metrics" "$base_url/metrics"
        expect_status 200 "$tmp_dir/metrics" -H "Authorization: Bearer $api_key" "$base_url/metrics"
    else
        expect_status 200 "$tmp_dir/unauthenticated-metrics" "$base_url/metrics"
    fi
    grep -q '^file_infrastructure_http_requests_total' "$tmp_dir/metrics" \
        || fail "metrics endpoint omitted HTTP request counters"
    curl --silent --dump-header "$tmp_dir/health.headers" --output /dev/null "$base_url/health"
    local request_id
    request_id="$(awk 'tolower($1) == "x-request-id:" {gsub(/\r/, ""); print $2; exit}' "$tmp_dir/health.headers")"
    [[ "$request_id" =~ ^[[:xdigit:]-]{36}$ ]] || fail "health response did not include a UUID request ID"
    docker logs "$container_id" >"$tmp_dir/structured-logs.jsonl" 2>&1
    python3 - "$tmp_dir/structured-logs.jsonl" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as log_file:
    events = [json.loads(line) for line in log_file if line.strip()]
requests = [event["fields"] for event in events if event.get("fields", {}).get("message") == "http request completed"]
assert requests, events
assert all("request_id" in event and "route" in event and "status" in event for event in requests), requests
assert all("path" not in event for event in requests), requests
PY
    expect_status 401 "$tmp_dir/unauthorized-upload" \
        --request POST --form "image=@$image_file" "$image_route"
    expect_status 201 "$tmp_dir/upload" \
        --request POST --form "image=@$upload_file" -H "Authorization: Bearer $api_key" "$image_route"
    printf 'not an image' >"$tmp_dir/not-image.bin"
    expect_status 409 "$tmp_dir/conflicting-upload" \
        --request POST --form "image=@$tmp_dir/not-image.bin" -H "Authorization: Bearer $api_key" "$image_route"
    expect_status 200 "$tmp_dir/put-upload" \
        --request PUT --form "image=@$image_file" -H "Authorization: Bearer $api_key" "$image_route"
    expect_status 201 "$tmp_dir/put-create" \
        --request PUT --form "image=@$image_file" -H "Authorization: Bearer $api_key" "$route/2"
    expect_status 204 "$tmp_dir/put-create-cleanup" \
        --request DELETE -H "Authorization: Bearer $api_key" "$route/2"

    if [[ "$auth_mode" == "default" ]]; then
        local async_route="$base_url/api/image-jobs/products/$resource-async/1"
        expect_status 401 "$tmp_dir/async-unauthorized" --request POST --form "image=@$image_file" "$async_route"
        local async_status
        async_status="$(request_status_with_headers "$tmp_dir/async-created" "$tmp_dir/async-created.headers" \
            --request POST --form "image=@$image_file" -H "Authorization: Bearer $api_key" "$async_route")"
        [[ "$async_status" == "202" ]] || fail "async POST returned HTTP $async_status: $(cat "$tmp_dir/async-created")"
        grep -qi '^Location: /api/image-jobs/' "$tmp_dir/async-created.headers" || fail "async POST omitted its job status Location"
        local async_job_id
        async_job_id="$(python3 - "$tmp_dir/async-created" <<'PY'
import json, sys
with open(sys.argv[1], encoding="utf-8") as f:
    print(json.load(f)["job_id"])
PY
)"
        expect_status 401 "$tmp_dir/async-status-unauthorized" "$base_url/api/image-jobs/$async_job_id"
        wait_for_image_job "$async_job_id" "$tmp_dir/async-status"
        python3 - "$tmp_dir/async-status" <<'PY' || fail "async POST job did not succeed"
import json, sys
with open(sys.argv[1], encoding="utf-8") as f:
    value = json.load(f)
assert value["status"] == "succeeded" and value["result"]["size_bytes"] > 0, value
PY
        expect_status 200 "$tmp_dir/async-get" -H "Authorization: Bearer $api_key" \
            "$base_url/api/images/products/$resource-async/1"
        expect_status 409 "$tmp_dir/async-post-conflict" --request POST --form "image=@$image_file" \
            -H "Authorization: Bearer $api_key" "$async_route"

        local async_put_key="smoke-put-$resource"
        async_status="$(request_status_with_headers "$tmp_dir/async-put" "$tmp_dir/async-put.headers" \
            --request PUT --form "image=@$image_file" -H "Authorization: Bearer $api_key" \
            -H "Idempotency-Key: $async_put_key" "$async_route")"
        [[ "$async_status" == "202" ]] || fail "async PUT returned HTTP $async_status: $(cat "$tmp_dir/async-put")"
        local async_put_job_id
        async_put_job_id="$(python3 - "$tmp_dir/async-put" <<'PY'
import json, sys
with open(sys.argv[1], encoding="utf-8") as f:
    print(json.load(f)["job_id"])
PY
)"
        wait_for_image_job "$async_put_job_id" "$tmp_dir/async-put-status"
        python3 - "$tmp_dir/async-put-status" <<'PY' || fail "async PUT job did not succeed"
import json, sys
with open(sys.argv[1], encoding="utf-8") as f:
    value = json.load(f)
assert value["status"] == "succeeded", value
PY
        async_status="$(request_status_with_headers "$tmp_dir/async-put-retry" "$tmp_dir/async-put-retry.headers" \
            --request PUT --form "image=@$image_file" -H "Authorization: Bearer $api_key" \
            -H "Idempotency-Key: $async_put_key" "$async_route")"
        [[ "$async_status" == "202" ]] || fail "idempotent async PUT retry returned HTTP $async_status"
        python3 - "$tmp_dir/async-put-retry" "$async_put_job_id" <<'PY' || fail "async PUT retry did not return the existing completed job"
import json, sys
with open(sys.argv[1], encoding="utf-8") as f:
    value = json.load(f)
assert value["job_id"] == sys.argv[2] and value["status"] == "succeeded", value
PY
        echo "PASS: durable async image POST/PUT, status, auth, conflicts, and idempotent retry"
    fi

    expect_status 400 "$tmp_dir/post-over-slot-limit" \
        --request POST --form "image=@$image_file" -H "Authorization: Bearer $api_key" "$route/$over_limit_slot"
    expect_status 400 "$tmp_dir/put-create-over-slot-limit" \
        --request PUT --form "image=@$image_file" -H "Authorization: Bearer $api_key" "$route/$over_limit_slot"

    if [[ "$read_auth_policy" == "required" ]]; then
        expect_status 401 "$tmp_dir/unauthorized-get" "$image_route"
        expect_status 401 "$tmp_dir/unauthorized-head" --head "$image_route"
        expect_status 401 "$tmp_dir/unauthorized-list" "$route"
        expect_status 401 "$tmp_dir/unauthorized-info" "$image_route/info"
        expect_status 401 "$tmp_dir/unauthorized-presign" --request POST "$image_route/presign"
    fi

    local get_status
    if [[ "$read_auth_policy" == "required" ]]; then
        get_status="$(request_status_with_headers "$tmp_dir/get" "$tmp_dir/get.headers" -H "Authorization: Bearer $api_key" "$image_route")"
    else
        get_status="$(request_status_with_headers "$tmp_dir/get" "$tmp_dir/get.headers" "$image_route")"
    fi
    [[ "$get_status" == "200" ]] || fail "expected HTTP 200 for image GET, got $get_status"
    [[ -s "$tmp_dir/get" ]] || fail "GET returned an empty image body in $auth_mode mode"
    local expected_cache_control='public, max-age=60'
    [[ "$read_auth_policy" == "required" ]] && expected_cache_control='private, max-age=60'
    grep -qi "^Cache-Control: $expected_cache_control" "$tmp_dir/get.headers" || fail "unexpected default Cache-Control policy"

    local etag last_modified
    etag="$(awk 'tolower($1) == "etag:" {sub(/^[^:]*:[[:space:]]*/, ""); gsub(/\r/, ""); print; exit}' "$tmp_dir/get.headers")"
    last_modified="$(awk 'tolower($1) == "last-modified:" {sub(/^[^:]*:[[:space:]]*/, ""); gsub(/\r/, ""); print; exit}' "$tmp_dir/get.headers")"
    if [[ -n "$etag" ]]; then
        expect_read_status 304 "$tmp_dir/etag-not-modified" -H "If-None-Match: $etag" "$image_route"
        [[ ! -s "$tmp_dir/etag-not-modified" ]] || fail "304 ETag response included a body"
    else
        echo "INFO: storage did not provide an ETag; conditional ETag check skipped"
    fi
    if [[ -n "$last_modified" ]]; then
        expect_read_status 304 "$tmp_dir/date-not-modified" -H "If-Modified-Since: $last_modified" "$image_route"
        [[ ! -s "$tmp_dir/date-not-modified" ]] || fail "304 date response included a body"
        expect_read_status 304 "$tmp_dir/head-not-modified" --head -H "If-Modified-Since: $last_modified" "$image_route"
    else
        echo "INFO: storage did not provide Last-Modified; conditional date checks skipped"
    fi

    expect_read_status 200 "$tmp_dir/head" --head "$image_route"
    grep -qi '^Content-Type: image/webp' "$tmp_dir/head" || fail "HEAD did not return image/webp"
    grep -qi '^Content-Length: [1-9][0-9]*' "$tmp_dir/head" || fail "HEAD did not return a positive Content-Length"
    grep -qi "^Cache-Control: $expected_cache_control" "$tmp_dir/head" || fail "HEAD omitted default Cache-Control policy"

    expect_read_status 200 "$tmp_dir/info" "$image_route/info"
    local max_dimension=1024
    local expected_profile="default"
    local expected_output_limit=102400
    [[ "$auth_mode" == "dimensions" || "$auth_mode" == "profiles" ]] && max_dimension=64
    if [[ "$auth_mode" == "profiles" ]]; then
        expected_profile="compact"
        expected_output_limit=51200
    fi
    python3 - "$tmp_dir/info" "$max_dimension" "$expected_profile" "$expected_output_limit" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as response_file:
    payload = json.load(response_file)
assert payload["namespace"] == "products", payload
assert payload["slot"] == 1, payload
assert payload["format"] == "webp", payload
assert payload["profile"] == sys.argv[3], payload
assert payload["size_bytes"] > 0, payload
assert payload["width"] > 0 and payload["height"] > 0, payload
max_dimension = int(sys.argv[2])
assert payload["width"] <= max_dimension and payload["height"] <= max_dimension, payload
if max_dimension == 64:
    assert payload["width"] == 64 and payload["height"] == 64, payload
assert payload["size_bytes"] <= 102400, payload
assert payload["size_bytes"] <= int(sys.argv[4]), payload
assert payload["etag"].startswith('"') and payload["etag"].endswith('"'), payload
assert payload["last_modified"], payload
PY

    expect_read_status 200 "$tmp_dir/list" "$route"
    python3 - "$tmp_dir/list" "$max_creatable_slot" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as response_file:
    payload = json.load(response_file)
assert payload["namespace"] == "products", payload
assert payload["max_creatable_slot"] == int(sys.argv[2]), payload
assert [image["slot"] for image in payload["images"]] == [1], payload
assert payload["images"][0]["size_bytes"] > 0, payload
if "etag" in payload["images"][0]:
    assert payload["images"][0]["etag"].startswith('"'), payload
PY

    if [[ "$auth_mode" == "max-slots" ]]; then
        local slot_filename
        printf -v slot_filename '%02d.webp' "$over_limit_slot"
        mkdir -p "$tmp_dir/seed/products/$resource"
        cp "$tmp_dir/get" "$tmp_dir/seed/products/$resource/$slot_filename"
        docker run --rm \
            --mount "type=volume,source=$storage_volume,target=/storage" \
            --mount "type=bind,source=$tmp_dir/seed,target=/seed,readonly" \
            rust:1.88-bookworm \
            sh -c "mkdir -p /storage/products/$resource && cp /seed/products/$resource/$slot_filename /storage/products/$resource/$slot_filename" \
            || fail "could not seed a pre-existing slot above IMAGE_MAX_SLOTS"
        local high_slot_route="$route/$over_limit_slot"
        expect_read_status 200 "$tmp_dir/get-over-limit-existing" "$high_slot_route"
        expect_read_status 200 "$tmp_dir/head-over-limit-existing" --head "$high_slot_route"
        expect_read_status 200 "$tmp_dir/info-over-limit-existing" "$high_slot_route/info"

        expect_read_status 200 "$tmp_dir/list-with-over-limit-existing" "$route"
        python3 - "$tmp_dir/list-with-over-limit-existing" "$max_creatable_slot" "$over_limit_slot" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as response_file:
    payload = json.load(response_file)
assert payload["max_creatable_slot"] == int(sys.argv[2]), payload
assert [image["slot"] for image in payload["images"]] == [1, int(sys.argv[3])], payload
PY

        expect_status 200 "$tmp_dir/put-replace-over-limit-existing" \
            --request PUT --form "image=@$image_file" -H "Authorization: Bearer $api_key" "$high_slot_route"
        expect_status 204 "$tmp_dir/delete-over-limit-existing" \
            --request DELETE -H "Authorization: Bearer $api_key" "$high_slot_route"
        expect_read_status 404 "$tmp_dir/get-deleted-over-limit-existing" "$high_slot_route"
        expect_read_status 200 "$tmp_dir/list-after-high-delete" "$route"
        python3 - "$tmp_dir/list-after-high-delete" "$max_creatable_slot" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as response_file:
    payload = json.load(response_file)
assert payload["max_creatable_slot"] == int(sys.argv[2]), payload
assert [image["slot"] for image in payload["images"]] == [1], payload
PY
    fi

    expect_read_status 501 "$tmp_dir/presign-unsupported" --request POST "$image_route/presign"
    python3 - "$tmp_dir/presign-unsupported" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as response_file:
    payload = json.load(response_file)
assert payload["error"] == "Presigned reads are not supported by this storage backend", payload
PY

    expect_status 401 "$tmp_dir/unauthorized-delete" --request DELETE "$image_route"
    expect_status 204 "$tmp_dir/delete" --request DELETE -H "Authorization: Bearer $api_key" "$image_route"
    expect_status 204 "$tmp_dir/delete-again" --request DELETE -H "Authorization: Bearer $api_key" "$image_route"
    expect_read_status 404 "$tmp_dir/get-after-delete" "$image_route"
    expect_read_status 200 "$tmp_dir/list-after-delete" "$route"
    python3 - "$tmp_dir/list-after-delete" "$max_creatable_slot" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as response_file:
    payload = json.load(response_file)
assert payload["max_creatable_slot"] == int(sys.argv[2]), payload
assert payload["images"] == [], payload
PY

    local resource_delete_route="$base_url/api/images/products/resource-delete-${auth_mode}"
    local sibling_route="$base_url/api/images/products/resource-delete-${auth_mode}-sibling"
    for slot in 1 2; do
        if (( slot <= max_creatable_slot )); then
            expect_status 201 "$tmp_dir/resource-delete-upload-$slot" \
                --request POST --form "image=@$image_file" -H "Authorization: Bearer $api_key" "$resource_delete_route/$slot"
        fi
    done
    expect_status 201 "$tmp_dir/resource-sibling-upload" \
        --request POST --form "image=@$image_file" -H "Authorization: Bearer $api_key" "$sibling_route/1"
    expect_status 401 "$tmp_dir/unauthorized-resource-delete" --request DELETE "$resource_delete_route"
    expect_status 204 "$tmp_dir/resource-delete" --request DELETE -H "Authorization: Bearer $api_key" "$resource_delete_route"
    expect_status 204 "$tmp_dir/resource-delete-again" --request DELETE -H "Authorization: Bearer $api_key" "$resource_delete_route"
    expect_read_status 404 "$tmp_dir/resource-delete-get" "$resource_delete_route/1"
    expect_read_status 200 "$tmp_dir/resource-sibling-preserved" "$sibling_route/1"
    expect_read_status 200 "$tmp_dir/resource-delete-empty-list" "$resource_delete_route"
    python3 - "$tmp_dir/resource-delete-empty-list" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as response_file:
    payload = json.load(response_file)
assert payload["images"] == [], payload
PY

    if [[ "$auth_mode" == "profiles" ]]; then
        python3 - "$tmp_dir/tiny.png" <<'PY'
import struct
import sys
import zlib

def chunk(kind, data):
    checksum = zlib.crc32(kind + data) & 0xFFFFFFFF
    return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", checksum)

width = height = 16
pixels = b"".join(bytes((0,)) + bytes((255, 0, 0)) * width for _ in range(height))
png = bytes((137, 80, 78, 71, 13, 10, 26, 10))
png += chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0))
png += chunk(b"IDAT", zlib.compress(pixels))
png += chunk(b"IEND", b"")
with open(sys.argv[1], "wb") as image_file:
    image_file.write(png)
PY
        local avatar_route="$base_url/api/images/avatars/profile-smoke/1"
        expect_status 201 "$tmp_dir/avatar-profile-upload" \
            --request POST --form "image=@$tmp_dir/tiny.png" -H "Authorization: Bearer $api_key" "$avatar_route"
        expect_status 200 "$tmp_dir/avatar-profile-info" -H "Authorization: Bearer $api_key" "$avatar_route/info"
        python3 - "$tmp_dir/avatar-profile-info" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as response_file:
    payload = json.load(response_file)
assert payload["profile"] == "avatar", payload
# This source is already 16x16 and fits within the profile's 32x32 bounds.
# Output limits must not upscale smaller inputs.
assert payload["width"] == 16 and payload["height"] == 16, payload
assert payload["size_bytes"] <= 25600, payload
PY
        expect_status 413 "$tmp_dir/avatar-input-inherits-global-limit" \
            --request POST --form "image=@$upload_file" -H "Authorization: Bearer $api_key" "$base_url/api/images/avatars/profile-smoke/2"

        local fallback_route="$base_url/api/images/misc/profile-smoke/1"
        expect_status 201 "$tmp_dir/default-profile-upload" \
            --request POST --form "image=@$tmp_dir/tiny.png" -H "Authorization: Bearer $api_key" "$fallback_route"
        expect_status 200 "$tmp_dir/default-profile-info" -H "Authorization: Bearer $api_key" "$fallback_route/info"
        python3 - "$base_url" "$api_key" "$tmp_dir/tiny.png" <<'PY'
import http.client
import sys
from urllib.parse import urlsplit

base, api_key, image_path = sys.argv[1:]
url = urlsplit(base)
boundary = "file-infrastructure-no-hints-boundary"
with open(image_path, "rb") as image_file:
    image = image_file.read()
body = (
    f"--{boundary}\r\n"
    'Content-Disposition: form-data; name="image"; filename="tiny.bin"\r\n'
    "\r\n"
).encode() + image + f"\r\n--{boundary}--\r\n".encode()
connection = http.client.HTTPConnection(url.hostname, url.port, timeout=10)
connection.putrequest("POST", "/api/images/misc/no-hints/2")
connection.putheader("Authorization", f"Bearer {api_key}")
connection.putheader("Content-Type", f"multipart/form-data; boundary={boundary}")
connection.putheader("Transfer-Encoding", "chunked")
connection.endheaders()
for offset in range(0, len(body), 37):
    chunk = body[offset:offset + 37]
    connection.send(f"{len(chunk):X}\r\n".encode() + chunk + b"\r\n")
connection.send(b"0\r\n\r\n")
response = connection.getresponse()
payload = response.read()
assert response.status == 201, (response.status, payload)
connection.close()
PY
        echo "PASS: upload without Content-Length or part Content-Type is detected from streamed bytes"
        python3 - "$tmp_dir/default-profile-info" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as response_file:
    payload = json.load(response_file)
assert payload["profile"] == "default", payload
# The 16x16 source is already inside the global 64x64 output bounds.
assert payload["width"] == 16 and payload["height"] == 16, payload
assert payload["size_bytes"] <= 102400, payload
PY
        expect_status 413 "$tmp_dir/unassigned-namespace-input-global-limit" \
            --request POST --form "image=@$upload_file" -H "Authorization: Bearer $api_key" "$base_url/api/images/misc/profile-smoke/2"
    fi

    stop_service
    echo "PASS: endpoint and auth smoke tests ($auth_mode authentication policy)"
}

if docker run --rm --read-only "$image_name" >"$tmp_dir/missing-api-key.log" 2>&1; then
    fail "default private read/write policy started without IMAGE_API_KEY"
fi
grep -q 'IMAGE_API_KEY is required when IMAGE_READ_AUTH or IMAGE_WRITE_AUTH is' "$tmp_dir/missing-api-key.log" \
    || fail "default auth policy did not report the missing API key"
echo "PASS: default private read/write policy requires IMAGE_API_KEY"

for policy_pair in \
    'IMAGE_READ_AUTH=none IMAGE_WRITE_AUTH=required' \
    'IMAGE_READ_AUTH=required IMAGE_WRITE_AUTH=none'; do
    read_policy="${policy_pair%% *}"
    write_policy="${policy_pair##* }"
    if docker run --rm --read-only --env "$read_policy" --env "$write_policy" "$image_name" \
        >"$tmp_dir/missing-key-$read_policy.log" 2>&1; then
        fail "$policy_pair unexpectedly started without IMAGE_API_KEY"
    fi
    grep -q 'IMAGE_API_KEY is required when IMAGE_READ_AUTH or IMAGE_WRITE_AUTH is' "$tmp_dir/missing-key-$read_policy.log" \
        || fail "$policy_pair did not require IMAGE_API_KEY"
done
echo "PASS: each independently protected policy requires IMAGE_API_KEY"

if docker run --rm --read-only --env GETMETHOD_AUTH=false "$image_name" >"$tmp_dir/removed-getmethod-auth.log" 2>&1; then
    fail "removed GETMETHOD_AUTH was silently accepted"
fi
grep -q 'GETMETHOD_AUTH has been removed' "$tmp_dir/removed-getmethod-auth.log" \
    || fail "removed GETMETHOD_AUTH did not report its replacement settings"
echo "PASS: removed GETMETHOD_AUTH is rejected with migration guidance"

if docker run --rm --read-only --env IMAGE_API_KEY="$api_key" --env IMAGE_READ_AUTH=invalid "$image_name" >"$tmp_dir/invalid-read-auth.log" 2>&1; then
    fail "invalid IMAGE_READ_AUTH unexpectedly started"
fi
grep -q "IMAGE_READ_AUTH must be either 'required' or 'none'" "$tmp_dir/invalid-read-auth.log" \
    || fail "invalid IMAGE_READ_AUTH did not report the expected startup error"
if docker run --rm --read-only --env IMAGE_API_KEY="$api_key" --env IMAGE_WRITE_AUTH=invalid "$image_name" >"$tmp_dir/invalid-write-auth.log" 2>&1; then
    fail "invalid IMAGE_WRITE_AUTH unexpectedly started"
fi
grep -q "IMAGE_WRITE_AUTH must be either 'required' or 'none'" "$tmp_dir/invalid-write-auth.log" \
    || fail "invalid IMAGE_WRITE_AUTH did not report the expected startup error"
echo "PASS: invalid read/write auth policies are rejected"

if docker run --rm --read-only --env IMAGE_API_KEY="$api_key" --env IMAGE_PRESIGN_TTL_SECONDS=0 "$image_name" >"$tmp_dir/invalid-ttl.log" 2>&1; then
    fail "IMAGE_PRESIGN_TTL_SECONDS=0 unexpectedly started"
fi
grep -q 'IMAGE_PRESIGN_TTL_SECONDS must be between 1 and 604800' "$tmp_dir/invalid-ttl.log" \
    || fail "invalid presign TTL did not report the expected startup error"
echo "PASS: invalid presigned URL TTL is rejected"

if docker run --rm --read-only --env IMAGE_READ_AUTH=none --env IMAGE_WRITE_AUTH=none \
    --env IMAGE_METRICS_ENABLED=true "$image_name" >"$tmp_dir/metrics-without-key.log" 2>&1; then
    fail "metrics endpoint enabled without an API key unexpectedly started"
fi
grep -q 'IMAGE_METRICS_ENABLED=true with IMAGE_METRICS_AUTH=true requires IMAGE_API_KEY' "$tmp_dir/metrics-without-key.log" \
    || fail "metrics without an API key did not report the expected startup error"
echo "PASS: authenticated metrics require an API key by default"

if docker run --rm --read-only --env IMAGE_READ_AUTH=none --env IMAGE_WRITE_AUTH=none \
    --env IMAGE_METRICS_ENABLED=true --env IMAGE_METRICS_AUTH=invalid "$image_name" \
    >"$tmp_dir/invalid-metrics-auth.log" 2>&1; then
    fail "invalid IMAGE_METRICS_AUTH unexpectedly started"
fi
grep -q "IMAGE_METRICS_AUTH must be 'true' or 'false'" "$tmp_dir/invalid-metrics-auth.log" \
    || fail "invalid IMAGE_METRICS_AUTH did not report the expected startup error"
echo "PASS: metrics authentication setting is validated"

if docker run --rm --read-only --env IMAGE_API_KEY="$api_key" --env IMAGE_RATE_LIMIT_WINDOW_SECONDS=0 "$image_name" >"$tmp_dir/invalid-rate-window.log" 2>&1; then
    fail "zero rate-limit window unexpectedly started"
fi
grep -q 'IMAGE_RATE_LIMIT_WINDOW_SECONDS must be between 1 and 86400' "$tmp_dir/invalid-rate-window.log" \
    || fail "invalid rate-limit window did not report the expected startup error"
echo "PASS: rate-limit window configuration is validated"

for setting in IMAGE_MAX_INPUT_BYTES IMAGE_MAX_OUTPUT_BYTES IMAGE_OUTPUT_WIDTH IMAGE_OUTPUT_HEIGHT IMAGE_MAX_SLOTS; do
    if docker run --rm --read-only --env "$setting=0" "$image_name" >"$tmp_dir/invalid-$setting.log" 2>&1; then
        fail "$setting=0 unexpectedly started"
    fi
    grep -q "$setting must be between 1" "$tmp_dir/invalid-$setting.log" \
        || fail "invalid $setting did not report the expected startup error"
done
echo "PASS: image limit configuration rejects zero values"

if docker run --rm --read-only \
    --env 'IMAGE_PROCESSING_PROFILES={"avatar":{"output_width":512}}' \
    --env 'IMAGE_NAMESPACE_PROFILES={"avatars":"missing"}' \
    "$image_name" >"$tmp_dir/invalid-profile.log" 2>&1; then
    fail "invalid processing profile configuration unexpectedly started"
fi
grep -Eq 'must set output_width and output_height together|references undefined image processing profile' "$tmp_dir/invalid-profile.log" \
    || fail "invalid processing profile did not report a profile configuration error"
echo "PASS: invalid processing profile configuration is rejected"

if docker run --rm --read-only \
    --env 'IMAGE_PROCESSING_PROFILES={"avatar":{"max_input_bytes":0}}' \
    --env 'IMAGE_NAMESPACE_PROFILES={"avatars":"avatar"}' \
    "$image_name" >"$tmp_dir/invalid-profile-input-limit.log" 2>&1; then
    fail "zero profile input limit unexpectedly started"
fi
grep -q 'Profile avatar max_input_bytes must be greater than zero' "$tmp_dir/invalid-profile-input-limit.log" \
    || fail "zero profile input limit did not report the expected startup error"
echo "PASS: processing profile input limits reject zero"

test_mode default
test_mode public-read
test_mode dimensions
test_mode profiles
test_mode max-slots
test_mode input-limit
test_mode output-limit
test_mode storage-audit

start_service private-read-public-write
expect_status 201 "$tmp_dir/public-write" \
    --request POST --form "image=@$image_file" "$base_url/api/images/products/public-write/1"
expect_status 401 "$tmp_dir/private-read" "$base_url/api/images/products/public-write/1"
expect_status 200 "$tmp_dir/private-read-authenticated" \
    -H "Authorization: Bearer $api_key" "$base_url/api/images/products/public-write/1"
stop_service
echo "PASS: private reads and explicitly public writes can be configured independently"

start_service none
expect_status 201 "$tmp_dir/no-auth-write" \
    --request POST --form "image=@$image_file" "$base_url/api/images/products/no-auth/1"
expect_status 200 "$tmp_dir/no-auth-read" "$base_url/api/images/products/no-auth/1"
expect_status 404 "$tmp_dir/no-auth-metrics-disabled" "$base_url/metrics"

slot_race_route="$base_url/api/images/products/concurrent-slot/1"
curl --silent --output "$tmp_dir/slot-race-upload.json" --write-out '%{http_code}' \
    --limit-rate 512k --form "image=@$race_image_file" "$slot_race_route" \
    >"$tmp_dir/slot-race-upload.status" &
upload_pid=$!
sleep 0.5
kill -0 "$upload_pid" 2>/dev/null || fail "LocalFS slot-race upload finished before DELETE"
status="$(curl --silent --output /dev/null --write-out '%{http_code}' --request DELETE "$slot_race_route")"
[[ "$status" == 204 ]] || fail "LocalFS slot DELETE during upload returned HTTP $status"
wait "$upload_pid" || true
status="$(cat "$tmp_dir/slot-race-upload.status")"
[[ "$status" == 409 ]] || fail "pre-delete LocalFS upload returned HTTP $status instead of 409"
expect_status 404 "$tmp_dir/slot-race-get" "$slot_race_route"

resource_race_route="$base_url/api/images/products/concurrent-resource"
curl --silent --output "$tmp_dir/resource-race-upload.json" --write-out '%{http_code}' \
    --limit-rate 512k --form "image=@$race_image_file" "$resource_race_route/1" \
    >"$tmp_dir/resource-race-upload.status" &
upload_pid=$!
sleep 0.5
kill -0 "$upload_pid" 2>/dev/null || fail "LocalFS resource-race upload finished before DELETE"
status="$(curl --silent --output /dev/null --write-out '%{http_code}' --request DELETE "$resource_race_route")"
[[ "$status" == 204 ]] || fail "LocalFS resource DELETE during upload returned HTTP $status"
wait "$upload_pid" || true
status="$(cat "$tmp_dir/resource-race-upload.status")"
[[ "$status" == 409 ]] || fail "pre-delete LocalFS resource upload returned HTTP $status instead of 409"
expect_status 404 "$tmp_dir/resource-race-get" "$resource_race_route/1"

cancel_route="$base_url/api/images/products/cancelled-upload/1"
curl --silent --output "$tmp_dir/cancelled-upload.json" --write-out '%{http_code}' \
    --limit-rate 512k --form "image=@$race_image_file" "$cancel_route" \
    >"$tmp_dir/cancelled-upload.status" &
upload_pid=$!
sleep 0.5
kill -0 "$upload_pid" 2>/dev/null || fail "LocalFS cancel-test upload finished before client cancellation"
kill "$upload_pid" 2>/dev/null || true
wait "$upload_pid" 2>/dev/null || true
sleep 0.2
expect_status 404 "$tmp_dir/cancelled-upload-get" "$cancel_route"

stop_service
echo "PASS: explicitly unprotected mode and LocalFS slot/resource DELETE races and cancellation"

start_service rate-limit
local_rate_route="$base_url/api/images/products/rate-limit"
expect_status 201 "$tmp_dir/rate-limit-upload" \
    --request POST --form "image=@$image_file" -H "Authorization: Bearer $api_key" "$local_rate_route/1"
status="$(curl --silent --dump-header "$tmp_dir/write-rate.headers" --output "$tmp_dir/write-rate.body" \
    --write-out '%{http_code}' --request PUT --form "image=@$image_file" \
    -H "Authorization: Bearer $api_key" "$local_rate_route/1")"
[[ "$status" == 429 ]] || fail "write rate limit returned HTTP $status instead of 429"
grep -qi '^Retry-After: [1-9]' "$tmp_dir/write-rate.headers" || fail "429 response omitted Retry-After"
for attempt in 1 2 3 4; do
    expect_status 200 "$tmp_dir/rate-limit-read-$attempt" \
        -H "Authorization: Bearer $api_key" "$local_rate_route/1"
done
status="$(curl --silent --dump-header "$tmp_dir/read-rate.headers" --output "$tmp_dir/read-rate.body" \
    --write-out '%{http_code}' -H "Authorization: Bearer $api_key" "$local_rate_route/1")"
[[ "$status" == 429 ]] || fail "read rate limit returned HTTP $status instead of 429"
grep -qi '^Retry-After: [1-9]' "$tmp_dir/read-rate.headers" || fail "read 429 response omitted Retry-After"
stop_service
echo "PASS: independent read/write rate limits return 429 with Retry-After"

start_service metrics-public
expect_status 200 "$tmp_dir/public-metrics-no-token" "$base_url/metrics"
grep -q '^file_infrastructure_http_requests_total' "$tmp_dir/public-metrics-no-token" \
    || fail "public metrics endpoint omitted HTTP request counters"
stop_service
echo "PASS: IMAGE_METRICS_AUTH=false permits metrics scraping without an API key"

start_service default
shutdown_route="$base_url/api/images/products/shutdown-drain/1"
curl --silent --show-error --output "$tmp_dir/shutdown-upload.json" --write-out '%{http_code}' \
    --limit-rate 128k --form "image=@$race_image_file" \
    -H "Authorization: Bearer $api_key" "$shutdown_route" \
    >"$tmp_dir/shutdown-upload.status" &
upload_pid=$!
sleep 0.5
kill -0 "$upload_pid" 2>/dev/null || fail "shutdown-test upload finished before SIGTERM"
docker stop --time 35 "$container_id" >/dev/null || fail "Docker did not stop the service within its 35-second grace period"
container_id=""
if ! wait "$upload_pid"; then
    fail "in-flight request failed while Docker stopped the service gracefully"
fi
status="$(cat "$tmp_dir/shutdown-upload.status")"
[[ "$status" == 201 ]] || fail "in-flight request returned HTTP $status during graceful Docker stop"
echo "PASS: Docker SIGTERM drained an active upload within the configured stop grace period"

echo "All File Infrastructure smoke tests passed. Containers used volatile tmpfs storage only."
