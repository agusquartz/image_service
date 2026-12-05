#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
core_bin="$repo_root/target/debug/file_infrastructure"
worker_bin="$repo_root/target/debug/image-worker"
if [[ ! -x "$core_bin" || ! -x "$worker_bin" ]]; then
  echo "Build the worker-only Core and image-worker first (see docs/deployment.md)." >&2
  exit 1
fi

tmp_dir="$(mktemp -d)"
core_pid=""
worker_pid=""
proxy_pid=""
cleanup() {
  if [[ -n "$worker_pid" ]]; then kill -TERM "$worker_pid" 2>/dev/null || true; fi
  if [[ -n "$proxy_pid" ]]; then kill -TERM "$proxy_pid" 2>/dev/null || true; fi
  if [[ -n "$core_pid" ]]; then kill -TERM "$core_pid" 2>/dev/null || true; fi
  if [[ -n "$worker_pid" ]]; then wait "$worker_pid" 2>/dev/null || true; fi
  if [[ -n "$proxy_pid" ]]; then wait "$proxy_pid" 2>/dev/null || true; fi
  if [[ -n "$core_pid" ]]; then wait "$core_pid" 2>/dev/null || true; fi
  if [[ "${KEEP_WORKER_SMOKE_LOGS:-0}" == "1" ]]; then
    echo "worker smoke artifacts: $tmp_dir" >&2
  else
    rm -rf "$tmp_dir"
  fi
}
trap cleanup EXIT

port="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')"
base_url="http://127.0.0.1:$port"
api_key="worker-smoke-api-key"
worker_token="worker-smoke-separate-token"
worker_transport="${WORKER_TRANSPORT:-tcp}"
storage_scheme="${WORKER_SMOKE_STORAGE_SCHEME:-fs}"
if [[ "$storage_scheme" == fs ]]; then
  storage_root="${WORKER_SMOKE_STORAGE_ROOT:-$tmp_dir/images}"
else
  storage_root="${WORKER_SMOKE_STORAGE_ROOT:-}"
fi
worker_socket="$tmp_dir/worker-core.sock"
core_socket_path=""
if [[ "$worker_transport" == uds ]]; then core_socket_path="$worker_socket"; fi
if [[ "$worker_transport" != uds && "$worker_transport" != tcp && "$worker_transport" != tls ]]; then
  echo "WORKER_TRANSPORT must be uds, tcp, or tls." >&2
  exit 1
fi

tls_port=""
if [[ "$worker_transport" == tls ]]; then
  tls_port="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')"
  openssl req -x509 -newkey rsa:2048 -nodes -keyout "$tmp_dir/ca.key" \
    -out "$tmp_dir/ca.pem" -subj "/CN=worker-smoke-ca" -days 1 >/dev/null 2>&1
  openssl req -newkey rsa:2048 -nodes -keyout "$tmp_dir/server.key" \
    -out "$tmp_dir/server.csr" -subj "/CN=localhost" >/dev/null 2>&1
  cat >"$tmp_dir/server.ext" <<'EOF'
subjectAltName=DNS:localhost,IP:127.0.0.1
extendedKeyUsage=serverAuth
EOF
  openssl x509 -req -in "$tmp_dir/server.csr" -CA "$tmp_dir/ca.pem" \
    -CAkey "$tmp_dir/ca.key" -CAcreateserial -out "$tmp_dir/server.pem" \
    -days 1 -extfile "$tmp_dir/server.ext" >/dev/null 2>&1
  openssl req -newkey rsa:2048 -nodes -keyout "$tmp_dir/client.key" \
    -out "$tmp_dir/client.csr" -subj "/CN=image-worker-smoke" >/dev/null 2>&1
  printf 'extendedKeyUsage=clientAuth\n' >"$tmp_dir/client.ext"
  openssl x509 -req -in "$tmp_dir/client.csr" -CA "$tmp_dir/ca.pem" \
    -CAkey "$tmp_dir/ca.key" -CAcreateserial -out "$tmp_dir/client.pem" \
    -days 1 -extfile "$tmp_dir/client.ext" >/dev/null 2>&1
fi

python3 - "$tmp_dir/input.png" <<'PY'
import binascii, pathlib, struct, sys, zlib
# Generate a valid 1x1 RGBA PNG so the test needs no checked-in image.
def chunk(kind, data):
    return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", binascii.crc32(kind + data) & 0xffffffff)
png = (b"\x89PNG\r\n\x1a\n" +
       chunk(b"IHDR", struct.pack(">IIBBBBB", 1, 1, 8, 6, 0, 0, 0)) +
       chunk(b"IDAT", zlib.compress(b"\x00\xff\x00\x00\xff")) +
       chunk(b"IEND", b""))
pathlib.Path(sys.argv[1]).write_bytes(png)
PY

start_core() {
  IMAGE_BIND="127.0.0.1:$port" \
  IMAGE_STORAGE_SCHEME="$storage_scheme" \
  IMAGE_STORAGE_ROOT="$storage_root" \
  IMAGE_JOB_DB_PATH="$tmp_dir/jobs.sqlite3" \
  IMAGE_API_KEY="$api_key" \
  IMAGE_READ_AUTH=required \
  IMAGE_WRITE_AUTH=required \
  IMAGE_WORKERS_ENABLED=true \
  IMAGE_WORKER_AUTH_TOKEN="$worker_token" \
  IMAGE_WORKER_ASSIGNMENT_TIMEOUT_SECONDS=20 \
  IMAGE_WORKER_PENDING_CAPACITY=8 \
  IMAGE_WORKER_SOCKET_PATH="$core_socket_path" \
  "$core_bin" >>"$tmp_dir/core.log" 2>&1 &
  core_pid=$!
}
start_core

for _ in {1..100}; do
  if curl -fsS "$base_url/health/ready" >/dev/null 2>&1; then break; fi
  if ! kill -0 "$core_pid" 2>/dev/null; then cat "$tmp_dir/core.log"; exit 1; fi
  sleep 0.1
done
curl -fsS "$base_url/health/ready" >/dev/null

if [[ "$worker_transport" == uds ]]; then
  IMAGE_WORKER_CORE_SOCKET="$worker_socket" \
  IMAGE_STORAGE_SCHEME="$storage_scheme" \
  IMAGE_STORAGE_ROOT="$storage_root" \
  IMAGE_WORKER_AUTH_TOKEN="$worker_token" \
  IMAGE_WORKER_ID=worker-smoke-1 \
  IMAGE_WORKER_MAX_IN_FLIGHT=1 \
  RUST_LOG=info \
  "$worker_bin" >"$tmp_dir/worker.log" 2>&1 &
elif [[ "$worker_transport" == tcp ]]; then
  IMAGE_WORKER_CORE_URL="$base_url" \
  IMAGE_STORAGE_SCHEME="$storage_scheme" \
  IMAGE_STORAGE_ROOT="$storage_root" \
  IMAGE_WORKER_AUTH_TOKEN="$worker_token" \
  IMAGE_WORKER_ID=worker-smoke-1 \
  IMAGE_WORKER_MAX_IN_FLIGHT=1 \
  RUST_LOG=info \
  "$worker_bin" >"$tmp_dir/worker.log" 2>&1 &
else
  IMAGE_WORKER_CORE_URL="https://localhost:$tls_port" \
  IMAGE_WORKER_TLS_CA_CERT_PATH="$tmp_dir/ca.pem" \
  IMAGE_WORKER_TLS_CLIENT_CERT_PATH="$tmp_dir/client.pem" \
  IMAGE_WORKER_TLS_CLIENT_KEY_PATH="$tmp_dir/client.key" \
  IMAGE_WORKER_HEARTBEAT_INTERVAL_SECONDS=2 \
  IMAGE_STORAGE_SCHEME="$storage_scheme" \
  IMAGE_STORAGE_ROOT="$storage_root" \
  IMAGE_WORKER_AUTH_TOKEN="$worker_token" \
  IMAGE_WORKER_ID=worker-smoke-1 \
  IMAGE_WORKER_MAX_IN_FLIGHT=1 \
  RUST_LOG=info \
  "$worker_bin" >"$tmp_dir/worker.log" 2>&1 &
fi
worker_pid=$!

if [[ "$worker_transport" == tls ]]; then
  python3 "$repo_root/scripts/worker_tls_proxy.py" \
    --listen "127.0.0.1:$tls_port" --upstream "$base_url" \
    --certificate "$tmp_dir/server.pem" --key "$tmp_dir/server.key" \
    --client-ca "$tmp_dir/ca.pem" >"$tmp_dir/proxy.log" 2>&1 &
  proxy_pid=$!
  # Wait for the proxy to listen; it rejects TLS clients without the test identity.
  for _ in {1..50}; do
    if curl --silent --show-error --fail --cacert "$tmp_dir/ca.pem" \
      --cert "$tmp_dir/client.pem" --key "$tmp_dir/client.key" \
      "https://localhost:$tls_port/health/ready" >/dev/null 2>&1; then break; fi
    sleep 0.1
  done
  curl --silent --show-error --fail --cacert "$tmp_dir/ca.pem" \
    --cert "$tmp_dir/client.pem" --key "$tmp_dir/client.key" \
    "https://localhost:$tls_port/health/ready" >/dev/null
  if curl --silent --show-error --fail --cacert "$tmp_dir/ca.pem" \
    "https://localhost:$tls_port/health/ready" >/dev/null 2>&1; then
    echo "TLS proxy accepted a client without a certificate." >&2
    exit 1
  fi
fi

for _ in {1..100}; do
  if grep -q 'image worker connected to Core' "$tmp_dir/worker.log"; then break; fi
  if ! kill -0 "$worker_pid" 2>/dev/null; then cat "$tmp_dir/worker.log"; exit 1; fi
  sleep 0.1
done
if ! grep -q 'image worker connected to Core' "$tmp_dir/worker.log"; then
  cat "$tmp_dir/core.log" "$tmp_dir/worker.log"
  echo "Worker did not register with Core in time." >&2
  exit 1
fi

# Prove that a surviving worker recovers its in-memory registration after Core restarts.
kill -TERM "$core_pid"
wait "$core_pid"
core_pid=""
start_core
for _ in {1..100}; do
  if curl -fsS "$base_url/health/ready" >/dev/null 2>&1; then break; fi
  if ! kill -0 "$core_pid" 2>/dev/null; then cat "$tmp_dir/core.log"; exit 1; fi
  sleep 0.1
done
curl -fsS "$base_url/health/ready" >/dev/null
for _ in {1..100}; do
  if [[ "$(grep -c 'worker registered with Core' "$tmp_dir/worker.log" || true)" -ge 2 ]]; then break; fi
  sleep 0.1
done
if [[ "$(grep -c 'worker registered with Core' "$tmp_dir/worker.log" || true)" -lt 2 ]]; then
  cat "$tmp_dir/core.log" "$tmp_dir/worker.log" >&2
  echo "Worker did not re-register after Core restart." >&2
  exit 1
fi

accepted="$(curl -fsS -H "Authorization: Bearer $api_key" \
  -F "image=@$tmp_dir/input.png;type=image/png" \
  "$base_url/api/image-jobs/products/worker-smoke/1")"
job_id="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["job_id"])' <<<"$accepted")"

for _ in {1..200}; do
  status_body="$(curl -fsS -H "Authorization: Bearer $api_key" "$base_url/api/image-jobs/$job_id")"
  job_status="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])' <<<"$status_body")"
  case "$job_status" in
    succeeded) break ;;
    failed|cancelled)
      echo "$status_body" >&2
      cat "$tmp_dir/core.log" "$tmp_dir/worker.log" >&2
      exit 1
      ;;
  esac
  sleep 0.1
done
if [[ "$job_status" != succeeded ]]; then
  echo "Timed out waiting for worker job $job_id; last status: $status_body" >&2
  cat "$tmp_dir/core.log" "$tmp_dir/worker.log" >&2
  exit 1
fi

curl -fsS -H "Authorization: Bearer $api_key" \
  "$base_url/api/images/products/worker-smoke/1" -o "$tmp_dir/result.webp"
python3 - "$tmp_dir/result.webp" <<'PY'
import pathlib, sys
data = pathlib.Path(sys.argv[1]).read_bytes()
assert len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP", "result is not a WebP image"
print(f"worker smoke test passed: published {len(data)} WebP bytes")
PY

sync_status="$(curl -sS -o "$tmp_dir/sync-post.json" -w '%{http_code}' \
  -H "Authorization: Bearer $api_key" \
  -F "image=@$tmp_dir/input.png;type=image/png" \
  "$base_url/api/images/products/worker-sync-smoke/1")"
if [[ "$sync_status" != "201" ]]; then
  cat "$tmp_dir/sync-post.json" "$tmp_dir/core.log" "$tmp_dir/worker.log" >&2
  echo "Worker-only synchronous POST returned HTTP $sync_status, expected 201." >&2
  exit 1
fi

sync_put_status="$(curl -sS -o "$tmp_dir/sync-put.json" -w '%{http_code}' \
  -X PUT -H "Authorization: Bearer $api_key" \
  -F "image=@$tmp_dir/input.png;type=image/png" \
  "$base_url/api/images/products/worker-sync-smoke/1")"
if [[ "$sync_put_status" != "200" ]]; then
  cat "$tmp_dir/sync-put.json" "$tmp_dir/core.log" "$tmp_dir/worker.log" >&2
  echo "Worker-only synchronous PUT returned HTTP $sync_put_status, expected 200." >&2
  exit 1
fi

curl -fsS -H "Authorization: Bearer $api_key" \
  "$base_url/api/images/products/worker-sync-smoke/1" -o "$tmp_dir/sync-result.webp"
python3 - "$tmp_dir/sync-result.webp" <<'PY'
import pathlib, sys
data = pathlib.Path(sys.argv[1]).read_bytes()
assert len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP", "sync result is not a WebP image"
print(f"worker-only synchronous POST/PUT passed: {len(data)} WebP bytes")
PY
