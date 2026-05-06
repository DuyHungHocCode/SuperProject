#!/usr/bin/env bash
# End-to-end smoke test:
#   1. Insert a row in Oracle.APPUSER.VU_AN
#   2. Verify CDC topic in Kafka
#   3. Verify a JSON file lands in MinIO/raw
#   4. Run Spark job creating an Iceberg table in MinIO/warehouse
#   5. Query the Iceberg table from Trino
set -euo pipefail
cd "$(dirname "$0")/.."

ORACLE_PWD_ENV="${ORACLE_PWD:-Oracle_Local_2026}"
APP_PWD_ENV="${ORACLE_APP_PWD:-app_local_2026}"

echo "[1/5] inserting row into Oracle..."
docker exec -i oracle bash -lc "sqlplus -s ${ORACLE_APP_USER:-APPUSER}/${APP_PWD_ENV}@//localhost:1521/FREEPDB1" <<'SQL'
INSERT INTO VU_AN (MA_VU_AN, TEN_VU_AN, TRANG_THAI, NGAY_THU_LY)
VALUES ('VA-E2E-' || TO_CHAR(SYSTIMESTAMP, 'HH24MISS'), 'E2E test row', 'TIEP_NHAN', SYSDATE);
COMMIT;
SQL

echo "[2/5] checking Kafka topic 'oracle.APPUSER.VU_AN' has events..."
sleep 5
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic oracle.APPUSER.VU_AN \
  --from-beginning --max-messages 1 --timeout-ms 30000

echo "[3/5] waiting for S3 sink to flush to MinIO/raw..."
deadline=$(( $(date +%s) + 180 ))
while :; do
  count=$(docker run --rm --network lakehouse \
    -e MC_HOST_local="http://${MINIO_ROOT_USER:-minioadmin}:${MINIO_ROOT_PASSWORD:-minioadmin123}@minio:9000" \
    minio/mc:latest ls --recursive local/raw/ 2>/dev/null | wc -l)
  if (( count > 0 )); then
    echo "  raw files visible: $count"
    break
  fi
  if (( $(date +%s) > deadline )); then
    echo "  TIMEOUT waiting for raw files"; exit 1
  fi
  sleep 10
done

echo "[4/5] creating Iceberg test table via Spark..."
docker exec spark spark-submit /opt/spark/jobs/create_test_iceberg_table.py

echo "[5/5] querying Iceberg table from Trino..."
docker exec trino trino --execute "SELECT * FROM iceberg.demo.smoke ORDER BY id" --output-format=ALIGNED

echo "E2E TEST PASSED."
