#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
minio_image="${MINIO_IMAGE:-pgsty/minio@sha256:b6bfe7239bfc83fb90d31612d9704d86039dd714f7904b3f1ad68f211e602372}"
minio_name="worker-minio-smoke-$$"
access_key="worker-minio-smoke-user"
secret_key="worker-minio-smoke-password-123"
bucket="worker-minio-smoke"
tmp_dir="$(mktemp -d)"

cleanup() {
  docker rm --force --volumes "$minio_name" >/dev/null 2>&1 || true
  rm -rf "$tmp_dir"
}
trap cleanup EXIT

docker image inspect "$minio_image" >/dev/null 2>&1 || docker pull "$minio_image"
docker run --detach --rm --name "$minio_name" \
  --tmpfs /data:rw,nosuid,size=256m,mode=1777 \
  --publish 127.0.0.1::9000 \
  --env "MINIO_ROOT_USER=$access_key" \
  --env "MINIO_ROOT_PASSWORD=$secret_key" \
  "$minio_image" server /data --console-address :9001 >/dev/null

minio_port="$(docker port "$minio_name" 9000/tcp | awk -F: 'NR == 1 {print $NF}')"
minio_url="http://127.0.0.1:$minio_port"
for _ in $(seq 1 100); do
  if curl --fail --silent "$minio_url/minio/health/live" >/dev/null; then break; fi
  sleep 0.2
done
curl --fail --silent "$minio_url/minio/health/live" >/dev/null || {
  docker logs "$minio_name" >&2 || true
  echo "MinIO did not become healthy." >&2
  exit 1
}

bucket_created=false
for _ in $(seq 1 5); do
  status="$(curl --silent --show-error --aws-sigv4 'aws:amz:us-east-1:s3' \
    --user "$access_key:$secret_key" -X PUT \
    --output "$tmp_dir/bucket-response" --write-out '%{http_code}' \
    "$minio_url/$bucket" || true)"
  if [[ "$status" == 200 || "$status" == 409 ]]; then
    bucket_created=true
    break
  fi
  sleep 0.2
done
if [[ "$bucket_created" != true ]]; then
  cat "$tmp_dir/bucket-response" >&2 || true
  docker logs "$minio_name" >&2 || true
  echo "Could not create the temporary MinIO bucket (HTTP $status)." >&2
  exit 1
fi

WORKER_TRANSPORT=tls \
WORKER_SMOKE_STORAGE_SCHEME=s3 \
IMAGE_STORAGE_BUCKET="$bucket" \
IMAGE_STORAGE_REGION=us-east-1 \
IMAGE_STORAGE_ENDPOINT="$minio_url" \
IMAGE_STORAGE_ACCESS_KEY_ID="$access_key" \
IMAGE_STORAGE_SECRET_ACCESS_KEY="$secret_key" \
bash "$repo_root/scripts/worker_smoke_test.sh"

echo "Remote worker mTLS smoke test passed with ephemeral MinIO storage."
