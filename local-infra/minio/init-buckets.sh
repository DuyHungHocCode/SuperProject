#!/bin/sh
# Create the three buckets used by the lakehouse and disable versioning so
# Iceberg snapshot semantics aren't doubled by S3 versioning.
set -e

mc alias set local http://minio:9000 "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}"

for bucket in raw validated warehouse; do
  if ! mc ls "local/${bucket}" >/dev/null 2>&1; then
    echo "[minio-init] creating bucket: ${bucket}"
    mc mb "local/${bucket}"
  else
    echo "[minio-init] bucket exists: ${bucket}"
  fi
  mc version suspend "local/${bucket}" >/dev/null 2>&1 || true
done

echo "[minio-init] done."
