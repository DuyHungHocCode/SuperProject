#!/usr/bin/env bash
# Per-component health probes. Non-fatal: prints status of each component.
set -uo pipefail
cd "$(dirname "$0")/.."

pass=0; fail=0
check() {
  local label=$1; shift
  if "$@" >/dev/null 2>&1; then
    printf "  [OK]   %s\n" "$label"; pass=$((pass+1))
  else
    printf "  [FAIL] %s\n" "$label"; fail=$((fail+1))
  fi
}

echo "==> Oracle"
check "listener reachable on localhost:1521" \
  bash -c 'echo > /dev/tcp/127.0.0.1/1521'
check "ARCHIVELOG enabled" \
  docker exec oracle bash -lc \
    "echo 'select log_mode from v\$database;' | sqlplus -s system/${ORACLE_PWD:-Oracle_Local_2026}@//localhost:1521/FREE | grep -q ARCHIVELOG"

echo "==> Kafka"
check "broker API reachable" \
  docker exec kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092

echo "==> MinIO"
check "health/live"  curl -sf http://localhost:9000/minio/health/live
check "raw bucket"        docker exec minio-init sh -c 'true' || \
  docker run --rm --network lakehouse minio/mc:latest sh -c \
    "mc alias set l http://minio:9000 ${MINIO_ROOT_USER:-minioadmin} ${MINIO_ROOT_PASSWORD:-minioadmin123} && mc ls l/raw"

echo "==> Iceberg REST"
check "GET /v1/config"   curl -sf http://localhost:8181/v1/config

echo "==> Kafka Connect"
check "GET /"            curl -sf http://localhost:8083/
check "S3 Sink plugin loaded" \
  bash -c 'curl -sf http://localhost:8083/connector-plugins | grep -q S3SinkConnector'
check "Debezium Oracle plugin loaded" \
  bash -c 'curl -sf http://localhost:8083/connector-plugins | grep -q OracleConnector'

echo "==> Trino"
check "GET /v1/info"     curl -sf http://localhost:8080/v1/info
check "iceberg catalog visible" \
  bash -c "docker exec trino trino --execute 'SHOW CATALOGS' 2>/dev/null | grep -q iceberg"

echo
echo "PASS=$pass  FAIL=$fail"
[[ $fail -eq 0 ]]
