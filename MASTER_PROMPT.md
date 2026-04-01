# MASTER PROMPT — Data Lakehouse Project (DEV Environment)

> **Môi trường:** Development (hướng tới Production-ready)
> **Ngày khởi tạo:** 2026-04-01
> **Phiên bản:** 2.0

---

## 1. BỐI CẢNH & MỤC TIÊU

Xây dựng nền tảng **Data Lakehouse on-premise** kết hợp hai luồng xử lý:
- **Batch Path:** Trích xuất định kỳ từ Oracle DB → transform → phục vụ BI/báo cáo
- **Streaming Path:** Xử lý sự kiện near real-time → sink vào Iceberg → phục vụ dashboard live

Toàn bộ stack sử dụng **open-source, không phát sinh license fee**, triển khai bằng Docker.

Chiến lược phát triển:
1. **Giai đoạn 1 (hiện tại):** Setup infrastructure từng phase với mock/sample data
2. **Giai đoạn 2 (sau):** Bổ sung business logic, schema thật, DAG schedule thật, BI reports

---

## 2. HẠ TẦNG SERVER

### 2.1 Server On-premise (Deploy target)
| Thông số | Giá trị |
|---|---|
| OS | Oracle Linux 8.10 |
| CPU | 24 cores |
| RAM | 24 GB |
| Storage | 50 GB (local, mở rộng sau lên ≥2TB cho production) |
| Network | Isolated LAN, **không có internet** |
| Docker | Docker Engine (không phải Docker Desktop) |
| Docker Compose | v2.x (`docker compose` command) |

### 2.2 Oracle Source Database
- Nằm trên **server khác trong cùng LAN**
- Kết nối qua JDBC: `jdbc:oracle:thin:@<ORACLE_HOST>:<ORACLE_PORT>/<ORACLE_SID>`
- Oracle JDBC driver (`ojdbc11.jar`) tải thủ công từ oracle.com và mount vào container

### 2.3 PC chuẩn bị (Ubuntu/Debian — có internet)
- Dùng để pull Docker images, build custom images, đóng gói artifact
- Workflow: `docker pull` → `docker save | gzip` → `scp` → `docker load`
- Không bao giờ `docker pull` trực tiếp trên server

### 2.4 Cấu trúc thư mục trên server
```
/opt/lakehouse/
├── .env.dev                        # Biến cấu hình — nguồn sự thật duy nhất
├── .env.prod                       # (dùng sau)
├── .env -> .env.dev                # symlink mặc định
├── docker-compose.minio.yml
├── docker-compose.metastore.yml
├── docker-compose.trino.yml
├── docker-compose.airflow.yml
├── docker-compose.superset.yml
├── docker-compose.kafka.yml
├── docker-compose.flink.yml
├── trino/
│   ├── catalog/
│   │   ├── iceberg.properties
│   │   └── oracle.properties
│   ├── jvm.config
│   └── config.properties
├── hive/
│   ├── metastore-site.xml
│   └── core-site.xml
├── flink/
│   ├── flink-conf.yaml
│   └── lib/                        # connector JARs (iceberg, kafka, avro)
├── dbt/
│   └── lakehouse_project/          # dbt project root
├── airflow/
│   ├── dags/
│   └── plugins/
└── data/                           # Docker named volumes mount point
    ├── minio/
    ├── postgres/
    └── kafka/
```

---

## 3. KIẾN TRÚC LUỒNG DỮ LIỆU

### 3.1 Batch Path
```
Oracle DB (source, LAN)
    │
    ▼
Airbyte [port 8000]
  - Full-load hoặc CDC (incremental)
  - Output: raw files → MinIO Bronze bucket
    │
    ▼
MinIO Bronze bucket  [s3a://bronze/]
  - Format: Parquet (raw) hoặc Iceberg (nếu connector hỗ trợ)
  - Immutable, append-only
    │
    ▼
Hive Metastore [port 9083]  ←──── PostgreSQL [port 5432]
  - Đăng ký Iceberg tables
  - Metadata: database, table, schema, partition specs, snapshots
    │
    ▼
Trino [port 8080]
  - Catalog: iceberg (qua HMS), oracle (JDBC)
  - Đọc Parquet/Iceberg từ MinIO qua S3A
    │
    ▼
dbt-trino (run as Docker job)
  - models/bronze/   → staging, type casting, dedup
  - models/silver/   → cleaned, joined, validated
  - models/gold/     → aggregated, business metrics
    │
    ├──► MinIO Silver bucket  [s3a://silver/]  — Iceberg format, partitioned
    └──► MinIO Gold bucket    [s3a://gold/]    — Iceberg format, aggregated
              │
              ▼
         Trino (query)
              │
              ▼
         Superset [port 8088]
              │
              ▼
         Người dùng (BI, báo cáo)

ORCHESTRATION: Airflow [port 8082]
  DAG: batch_pipeline
    Task 1: trigger Airbyte sync (REST API)
    Task 2: wait for sync completion
    Task 3: dbt run --select +silver
    Task 4: dbt run --select +gold
    Task 5: dbt test
```

### 3.2 Streaming Path
```
Oracle CDC / App Events
    │
    ├── Kafka Connect [port 8083] + Debezium Oracle Connector
    │     CDC từ Oracle redo logs → Kafka topic (Avro)
    │
    ▼
Kafka Broker [port 9092]
  - 1 broker (dev), replication.factor=1
  - Topics: oracle.schema.table (Debezium convention)
  - Message format: Avro
    │
Schema Registry [port 8081]
  - Lưu Avro schemas
  - Kafka Connect và Flink đều dùng
    │
    ▼
Apache Flink [JobManager: 8081, REST: 8081]
  - Flink SQL hoặc Java/Python job
  - Source: Kafka connector (flink-connector-kafka)
  - Sink: Iceberg connector (iceberg-flink-runtime)
  - Transform: filter, enrich, aggregate theo window
    │
    ├──► MinIO Silver bucket (Iceberg) — cleaned stream data
    └──► MinIO Gold bucket  (Iceberg) — aggregated stream metrics
              │
              ▼
         Trino (shared query engine với Batch)
              │
              ▼
         Superset (real-time dashboard, auto-refresh)
```

---

## 4. TECHNOLOGY STACK — VERSIONS CỐ ĐỊNH

| Component | Image / Package | Version | License |
|---|---|---|---|
| Airbyte | `airbyte/airbyte` | latest (đã cài) | MIT / ELv2 |
| MinIO | `minio/minio` | `RELEASE.2024-01-01T00-00-00Z` hoặc latest | AGPL-3.0 |
| MinIO Client | `minio/mc` | latest | AGPL-3.0 |
| PostgreSQL | `postgres` | `14-alpine` | PostgreSQL License |
| Hive Metastore | `apache/hive` | `3.1.3` | Apache 2.0 |
| Trino | `trinodb/trino` | `435` | Apache 2.0 |
| dbt-core | `ghcr.io/dbt-labs/dbt-trino` | `1.7.0` | Apache 2.0 |
| Airflow | `apache/airflow` | `2.8.1-python3.11` | Apache 2.0 |
| Superset | `apache/superset` | `3.1.0` | Apache 2.0 |
| Zookeeper | `bitnami/zookeeper` | `3.8` | Apache 2.0 |
| Kafka Broker | `bitnami/kafka` | `3.6` | Apache 2.0 |
| Schema Registry | `confluentinc/cp-schema-registry` | `7.6.1` | Confluent CCL |
| Kafka Connect | `confluentinc/cp-kafka-connect` | `7.6.1` | Confluent CCL |
| Flink | `flink` | `1.18-scala_2.12-java11` | Apache 2.0 |
| Oracle JDBC | `ojdbc11.jar` | `21.x` | Oracle Free Use |

> **Bitnami Kafka** được chọn thay `cp-kafka` để tránh CCL cho core broker.
> **Schema Registry & Kafka Connect** vẫn dùng Confluent vì không có bản Apache tương đương; CCL cho phép self-host nội bộ.

---

## 5. CẤU HÌNH CENTRALIZED — `.env.dev`

```env
# ============================================================
# GLOBAL
# ============================================================
COMPOSE_PROJECT_NAME=lakehouse
ENVIRONMENT=dev
DATA_ROOT=/opt/lakehouse/data
CONFIG_ROOT=/opt/lakehouse

# ============================================================
# NETWORK
# ============================================================
SERVER_IP=192.168.1.100          # << SỬA thành IP thực của server
ORACLE_SOURCE_HOST=192.168.1.50  # << SỬA thành IP Oracle source DB
ORACLE_SOURCE_PORT=1521
ORACLE_SOURCE_SID=ORCL
ORACLE_SOURCE_USER=readonly_user
ORACLE_SOURCE_PASSWORD=changeme
INTERNAL_NETWORK=lakehouse-net

# ============================================================
# MINIO
# ============================================================
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=minioadmin123
MINIO_API_PORT=9000
MINIO_CONSOLE_PORT=9001
MINIO_DATA_DIR=${DATA_ROOT}/minio
S3_ENDPOINT=http://${SERVER_IP}:9000
S3_ACCESS_KEY=${MINIO_ROOT_USER}
S3_SECRET_KEY=${MINIO_ROOT_PASSWORD}
S3_PATH_STYLE_ACCESS=true
S3_BUCKET_BRONZE=bronze
S3_BUCKET_SILVER=silver
S3_BUCKET_GOLD=gold

# ============================================================
# POSTGRESQL
# ============================================================
POSTGRES_HOST=postgres
POSTGRES_PORT=5432
POSTGRES_USER=lakehouse
POSTGRES_PASSWORD=lakehouse123
POSTGRES_DATA_DIR=${DATA_ROOT}/postgres
HMS_DB=hive_metastore
AIRFLOW_DB=airflow_db

# ============================================================
# HIVE METASTORE
# ============================================================
HMS_PORT=9083
HMS_WAREHOUSE_DIR=s3a://bronze/warehouse

# ============================================================
# TRINO
# ============================================================
TRINO_PORT=8080
TRINO_JVM_MAX_HEAP=5GB
TRINO_QUERY_MAX_MEMORY=8GB
TRINO_QUERY_MAX_MEMORY_PER_NODE=4GB
TRINO_QUERY_MAX_TOTAL_MEMORY_PER_NODE=5GB

# ============================================================
# AIRFLOW
# ============================================================
AIRFLOW_PORT=8082
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_PASSWORD=admin123
AIRFLOW_FERNET_KEY=<run: python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())">
AIRFLOW_SECRET_KEY=airflow-dev-secret
AIRFLOW_EXECUTOR=LocalExecutor
AIRFLOW_LOGS_DIR=${DATA_ROOT}/airflow/logs

# ============================================================
# SUPERSET
# ============================================================
SUPERSET_PORT=8088
SUPERSET_SECRET_KEY=superset-dev-secret-key-change-in-prod
SUPERSET_ADMIN_USER=admin
SUPERSET_ADMIN_PASSWORD=admin123
SUPERSET_ADMIN_EMAIL=admin@lakehouse.local

# ============================================================
# KAFKA
# ============================================================
KAFKA_BROKER_PORT=9092
KAFKA_BROKER_INTERNAL_PORT=29092
KAFKA_LOG_RETENTION_HOURS=168
KAFKA_LOG_SEGMENT_BYTES=536870912
KAFKA_DATA_DIR=${DATA_ROOT}/kafka
ZOOKEEPER_PORT=2181

# ============================================================
# SCHEMA REGISTRY & KAFKA CONNECT
# ============================================================
SCHEMA_REGISTRY_PORT=8081
KAFKA_CONNECT_PORT=8083

# ============================================================
# FLINK
# ============================================================
FLINK_JM_PORT=8084
FLINK_JM_HEAP_MB=1024
FLINK_TM_HEAP_MB=2048
FLINK_PARALLELISM_DEFAULT=2
FLINK_CHECKPOINT_DIR=s3a://bronze/flink-checkpoints
```

---

## 6. PHÂN BỔ TÀI NGUYÊN (DEV — 24GB RAM)

| Service | RAM Limit | RAM Typical | Ghi chú |
|---|---|---|---|
| Airbyte (đã cài) | 3 GB | 2 GB | Platform + connectors |
| MinIO | 1 GB | 512 MB | Object storage |
| PostgreSQL | 512 MB | 256 MB | Metadata DB |
| Hive Metastore | 1 GB | 512 MB | Iceberg catalog |
| Trino | 6 GB | 5 GB | JVM heap 5GB |
| Airflow | 2 GB | 1.5 GB | LocalExecutor |
| Superset | 1.5 GB | 1 GB | Flask + cache |
| Zookeeper | 512 MB | 256 MB | |
| Kafka Broker | 2 GB | 1.5 GB | JVM heap 1GB |
| Schema Registry | 512 MB | 256 MB | |
| Kafka Connect | 1.5 GB | 1 GB | JVM + connectors |
| Flink JM | 1.5 GB | 1 GB | |
| Flink TM | 2.5 GB | 2 GB | Heap 2GB |
| OS + Docker | 2 GB | 2 GB | |
| **Tổng** | **~26 GB** | **~20 GB** | Không chạy all đồng thời |

**Quy tắc vận hành DEV:**
- Batch stack (Phases 1-6): ~15 GB — chạy cùng lúc được
- Streaming stack (Phases 7-8): thêm ~6 GB — tắt Airbyte nếu cần
- **Không** bật toàn bộ stack cùng lúc khi RAM chỉ 24 GB

---

## 7. NETWORKING

```
Docker network: lakehouse-net (bridge)

Service           Container Name    Internal Port    Host Port (DEV)
─────────────────────────────────────────────────────────────────────
MinIO API         minio             9000             9000
MinIO Console     minio             9001             9001
PostgreSQL        postgres          5432             5432 (localhost only)
Hive Metastore    hive-metastore    9083             9083 (internal only)
Trino             trino             8080             8080
Airflow           airflow           8080             8082
Superset          superset          8088             8088
Zookeeper         zookeeper         2181             2181 (internal only)
Kafka             kafka             9092             9092
Schema Registry   schema-registry   8081             8081
Kafka Connect     kafka-connect     8083             8083
Flink JM          flink-jobmanager  8081             8084
```

> **Lưu ý DEV:** Tất cả host ports bind `0.0.0.0` để truy cập từ PC qua SSH tunnel hoặc LAN.
> **Production:** Chỉ expose port cần thiết ra ngoài, còn lại internal only.

---

## 8. PHASED SETUP ORDER

### Phase 0 — ✅ Airbyte (Đã hoàn thành)
**Verify:** Airbyte UI truy cập được, tạo được source Oracle connection

---

### Phase 1 — MinIO
**Mục tiêu:** Object storage hoạt động, 3 buckets tạo sẵn

**Services:** `minio`, `minio-mc` (init job)

**Verify checklist:**
- [ ] MinIO Console truy cập tại `http://SERVER_IP:9001`
- [ ] 3 buckets tồn tại: `bronze`, `silver`, `gold`
- [ ] Upload 1 file test qua mc: `mc cp test.parquet minio/bronze/test/`
- [ ] Download lại file đó thành công

---

### Phase 2 — PostgreSQL + Hive Metastore
**Mục tiêu:** Iceberg catalog vận hành, đăng ký được tables

**Services:** `postgres`, `hive-metastore`

**Config key:**
- `metastore-site.xml`: point S3A endpoint đến MinIO
- `core-site.xml`: AWS credentials = MinIO credentials

**Verify checklist:**
- [ ] PostgreSQL có 2 databases: `hive_metastore`, `airflow_db`
- [ ] HMS khởi động không lỗi: `docker logs hive-metastore | grep "Starting Hive Metastore"`
- [ ] HMS port 9083 respond: `nc -zv SERVER_IP 9083`

---

### Phase 3 — Trino
**Mục tiêu:** Query được Iceberg tables trên MinIO

**Services:** `trino`

**Catalog files:**
- `iceberg.properties`: connector=iceberg, hive.metastore.uri=thrift://hive-metastore:9083
- `oracle.properties`: connector=oracle, JDBC url đến Oracle source

**Verify checklist:**
- [ ] `SHOW CATALOGS` → thấy `iceberg`, `oracle`
- [ ] `SHOW SCHEMAS IN iceberg` → không lỗi
- [ ] Tạo test table: `CREATE TABLE iceberg.bronze.test ... WITH (format='PARQUET')`
- [ ] `SELECT * FROM iceberg.bronze.test` → có data
- [ ] Query Oracle source: `SELECT COUNT(*) FROM oracle.schema.some_table`

---

### Phase 4 — dbt + dbt-trino
**Mục tiêu:** dbt connect được Trino, chạy được model mẫu

**Services:** `dbt` (run as one-off container, không phải service thường trực)

**Project structure:**
```
dbt/lakehouse_project/
├── dbt_project.yml
├── profiles.yml          # Trino connection config
├── models/
│   ├── bronze/           # staging from raw
│   ├── silver/           # cleaned & typed
│   └── gold/             # aggregated
└── tests/
```

**Verify checklist:**
- [ ] `dbt debug` → All checks passed
- [ ] `dbt run --select bronze.stg_test` → 1 model thành công
- [ ] `dbt test` → tests pass

---

### Phase 5 — Apache Airflow
**Mục tiêu:** DAG chạy được E2E batch pipeline

**Services:** `airflow-webserver`, `airflow-scheduler`, `airflow-init` (init job)

**DAGs:**
- `batch_pipeline.py`: Airbyte trigger → wait → dbt bronze → dbt silver → dbt gold → dbt test

**Verify checklist:**
- [ ] Airflow UI tại `http://SERVER_IP:8082`
- [ ] DAG `batch_pipeline` hiển thị, không parse error
- [ ] Manual trigger DAG thành công (dùng mock data)
- [ ] Tất cả tasks green

---

### Phase 6 — Apache Superset
**Mục tiêu:** Dashboard đọc được data từ Gold layer qua Trino

**Services:** `superset`, `superset-init` (init job)

**Connection string:** `trino://trino:8080/iceberg`

**Verify checklist:**
- [ ] Superset UI tại `http://SERVER_IP:8088`
- [ ] Database connection test passed
- [ ] Tạo được 1 chart từ Gold table mẫu
- [ ] Chart render không lỗi

---

### Phase 7 — Kafka Stack
**Mục tiêu:** Message flowing từ source đến topic

**Services:** `zookeeper`, `kafka`, `schema-registry`, `kafka-connect`

**Connectors cần cài vào Kafka Connect image:**
- `debezium-connector-oracle` (copy vào `/usr/share/java/kafka-connect/`)

**Verify checklist:**
- [ ] Kafka broker healthy: `kafka-topics.sh --list --bootstrap-server kafka:9092`
- [ ] Schema Registry API: `curl http://SERVER_IP:8081/subjects`
- [ ] Tạo topic test: `kafka-topics.sh --create --topic test-topic`
- [ ] Producer → Consumer nhận được message
- [ ] Schema đăng ký được Avro schema

---

### Phase 8 — Apache Flink
**Mục tiêu:** Flink job consume Kafka → sink vào Iceberg trên MinIO

**Services:** `flink-jobmanager`, `flink-taskmanager`

**JARs cần mount vào `flink/lib/`:**
```
flink-connector-kafka-3.1.0-1.18.jar
iceberg-flink-runtime-1.18-1.4.3.jar
flink-avro-confluent-registry-1.18.0.jar
aws-java-sdk-bundle-1.12.x.jar
hadoop-aws-3.3.x.jar
```

**Verify checklist:**
- [ ] Flink UI tại `http://SERVER_IP:8084`
- [ ] Submit test SQL job: Kafka source → print sink
- [ ] Submit Iceberg sink job: Kafka source → Iceberg table trong MinIO silver
- [ ] Trino đọc được data vừa sink: `SELECT * FROM iceberg.silver.stream_test LIMIT 10`
- [ ] Flink checkpoint ghi được vào MinIO

---

## 9. OFFLINE IMAGE TRANSFER WORKFLOW

```bash
# ===== TRÊN PC UBUNTU (có internet) =====

# 1. Pull tất cả images cho 1 phase
docker pull minio/minio:latest
docker pull minio/mc:latest

# 2. Save thành archive
docker save minio/minio:latest minio/mc:latest | gzip > phase1-minio.tar.gz

# 3. Transfer lên server
scp phase1-minio.tar.gz user@192.168.1.100:/opt/lakehouse/images/

# ===== TRÊN SERVER (qua SSH) =====

# 4. Load images
docker load < /opt/lakehouse/images/phase1-minio.tar.gz

# 5. Verify
docker images | grep minio

# 6. Start services
cd /opt/lakehouse
docker compose -f docker-compose.minio.yml --env-file .env up -d
```

---

## 10. ICEBERG TABLE FORMAT & PARTITIONING CONVENTION

```sql
-- Bronze: raw, partition by ingestion date
CREATE TABLE iceberg.bronze.raw_orders (
    id          BIGINT,
    data        VARCHAR,
    _ingested_at TIMESTAMP
)
WITH (
    format = 'PARQUET',
    partitioning = ARRAY['day(_ingested_at)'],
    location = 's3a://bronze/raw_orders'
);

-- Silver: cleaned, partition by event date
CREATE TABLE iceberg.silver.orders (
    order_id    BIGINT,
    customer_id BIGINT,
    amount      DECIMAL(18,2),
    status      VARCHAR,
    order_date  DATE,
    _updated_at TIMESTAMP
)
WITH (
    format = 'PARQUET',
    partitioning = ARRAY['month(order_date)'],
    location = 's3a://silver/orders'
);

-- Gold: aggregated, no partition hoặc by month
CREATE TABLE iceberg.gold.daily_revenue (
    report_date DATE,
    total_orders BIGINT,
    total_revenue DECIMAL(18,2)
)
WITH (
    format = 'PARQUET',
    location = 's3a://gold/daily_revenue'
);
```

---

## 11. VERIFY END-TO-END (Sau khi hoàn thành Phase 1-6)

```
1. MinIO: Bronze bucket có file Parquet từ Airbyte
2. Trino: SELECT được file đó qua iceberg catalog
3. dbt: Transform tạo Silver & Gold tables
4. Airflow: DAG chạy tự động theo schedule, tất cả tasks green
5. Superset: Dashboard Donut/Bar chart từ Gold.daily_revenue hiển thị
```

```
End-to-end streaming (Phase 7-8):
1. Produce 1 event vào Kafka topic
2. Flink job nhận và process
3. Data xuất hiện trong iceberg.silver.stream_test
4. Trino SELECT thấy record mới (trong vài giây)
5. Superset auto-refresh chart hiển thị data mới
```

---

## 12. RÀNG BUỘC & QUY TẮC BẮT BUỘC

### Môi trường
- **TUYỆT ĐỐI KHÔNG** `docker pull`, `wget`, `curl` từ internet trên server
- Mọi binary, jar, image đều được chuẩn bị trên PC và transfer qua SCP
- Oracle JDBC `ojdbc11.jar` mount vào container, không build vào image

### Cấu hình
- **Một nguồn sự thật duy nhất:** `.env.dev` — không hardcode giá trị trong yml
- MinIO endpoint luôn dùng internal IP/hostname, không dùng `localhost` trong container
- Tất cả services thuộc cùng Docker network `lakehouse-net`

### Data & Storage
- Bronze bucket: **append-only, không xóa, không sửa** raw files
- Kafka retention: 7 ngày (dev), tránh đầy disk
- Iceberg snapshots: cleanup định kỳ bằng `expire_snapshots()` để tránh metadata phình

### Docker Compose
- Tách file yml theo component — không gộp tất cả vào 1 file
- Named volumes cho tất cả data persistence (không dùng bind mount cho data)
- Healthcheck bắt buộc cho: postgres, minio, hive-metastore, kafka
- Log rotation: `{"max-size": "100m", "max-file": "3"}`

### Security (DEV — tối thiểu, Production phải thắt chặt hơn)
- Không expose PostgreSQL ra ngoài host (bind `127.0.0.1:5432`)
- Không expose Hive Metastore ra ngoài Docker network
- MinIO, Superset, Airflow đổi password mặc định ngay khi cài
- `.env.dev` không được commit lên git (`echo ".env*" >> .gitignore`)

---

## 13. ROADMAP PRODUCTION (Tham khảo)

Sau khi DEV ổn định end-to-end:

| Hạng mục | DEV | Production |
|---|---|---|
| MinIO | Single-node | 4-drive erasure coding |
| Trino | Single node | Coordinator + 2 Workers |
| Kafka | 1 broker | 3 brokers, RF=3 |
| Airflow | LocalExecutor | CeleryExecutor + Redis |
| Storage | 50 GB | ≥ 2 TB |
| RAM | 24 GB | 64 GB+ |
| Auth | Basic | LDAP/AD, mTLS |
| Monitoring | Không | Prometheus + Grafana |
| Backup | Không | `mc mirror` + `pg_dump` cron |
| TLS | Không | Cert cho tất cả endpoints |