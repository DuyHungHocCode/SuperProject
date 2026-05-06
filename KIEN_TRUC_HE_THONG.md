# Kiến trúc Hệ thống Data Pipeline — Tòa án

> **Phiên bản:** 2.0 — Staging Layer thay bằng MinIO Object Storage  
> **Cập nhật:** 2026-05-06

---

## 1. Tổng quan kiến trúc

Hệ thống thu thập dữ liệu real-time từ Oracle OLTP nghiệp vụ Tòa án, xử lý qua nhiều lớp, và phục vụ báo cáo / tra cứu cho người dùng cuối.

```
Oracle OLTP
    │ (Redo / Archive Logs)
    ▼
Debezium CDC
    │ (CDC JSON events)
    ▼
Apache Kafka
    │ (Kafka S3 Sink / Flink Sink)
    ▼
MinIO  ◄─── STAGING LAYER (Object Storage)
    │ (Spark/Flink đọc Parquet/Avro)
    ▼
Spark / Flink
    │ (Iceberg Write API)
    ▼
Hive + Apache Iceberg  ◄─── CORE DWH (MinIO làm underlying storage)
    │ (Iceberg REST Catalog)
    ▼
Trino (Distributed SQL)
    │ (JDBC / REST)
    ┌──────┬──────┬──────┐
    ▼      ▼      ▼      ▼
  Portal  API  Jasper Superset
```

---

## 2. Chi tiết từng lớp

### Layer 1 — Source: Oracle OLTP

| Thuộc tính | Giá trị |
|---|---|
| Công nghệ | Oracle Database |
| Vai trò | Hệ thống OLTP nghiệp vụ Tòa án (single source of truth) |
| Dữ liệu | Transactional data: hồ sơ, phiên tòa, phán quyết, cán bộ... |
| CDC feed | Redo logs + Archive logs |
| Impact | Zero — CDC đọc log, không query trực tiếp |

**Yêu cầu cấu hình:**
- Bật Oracle Supplemental Logging (minimal / all columns) để có đủ before/after image
- Archive logs được giữ đủ lâu cho Debezium lag recovery

---

### Layer 2 — CDC: Debezium

| Thuộc tính | Giá trị |
|---|---|
| Công nghệ | Debezium Oracle Connector (Kafka Connect) |
| Phương thức | Log-based CDC qua Oracle LogMiner |
| Output | CDC event JSON: op, before, after, SCN, commit_ts |
| DDL capture | DDL changes → topic `SCHEMA_CHANGE` |
| Guarantee | At-least-once delivery |

**Event structure:**
```json
{
  "op": "u",
  "before": { "MA_VU_AN": "001", "TRANG_THAI": "DANG_XU_LY" },
  "after":  { "MA_VU_AN": "001", "TRANG_THAI": "KET_THUC" },
  "source": { "scn": 1234567, "commit_ts": 1746508800000, "table": "VU_AN" }
}
```

---

### Layer 3 — Streaming: Apache Kafka

| Thuộc tính | Giá trị |
|---|---|
| Công nghệ | Apache Kafka |
| Vai trò | Event streaming backbone, buffer, decoupler |
| Topics | `DB_CHANGE.<TABLE>`, `SCHEMA_CHANGE`, `AUDIT` |
| Partition | Theo business key (MA_VU_AN, MA_CANBO...) |
| Retention | Đủ dài để replay (>= 7 ngày, tuỳ SLA) |

**Tại sao cần Kafka:**
- Kafka down ≠ Debezium mất event (log offset được giữ)
- MinIO writer có thể lag mà không block CDC capture
- Nhiều consumer (MinIO sink, audit sink) đọc độc lập

---

### Layer 4 — Staging: MinIO Object Storage ⭐ *(thay thế Oracle Staging)*

| Thuộc tính | Giá trị |
|---|---|
| Công nghệ | MinIO (S3-compatible Object Storage) |
| Vai trò | RAW landing zone + validated delta storage |
| Format | Apache Parquet (columnar, splittable) hoặc Apache Avro |
| Ghi từ | Kafka S3 Sink Connector hoặc Flink/Spark Streaming |
| Đọc bởi | Apache Spark / Apache Flink |

#### 4.1 Cấu trúc bucket

```
minio/
├── raw/                          # CDC events raw từ Kafka (append-only)
│   ├── db_change/
│   │   ├── VU_AN/               # Parquet files phân theo date partition
│   │   │   └── year=2026/month=05/day=06/
│   │   │       └── part-00001-<uuid>.parquet
│   │   ├── CANBO/
│   │   └── <TABLE>/
│   ├── schema_change/           # DDL events
│   └── audit/                   # Audit markers
│
├── validated/                   # Đã validate, standardize (output của Spark job)
│   ├── VU_AN/
│   └── <TABLE>/
│
└── warehouse/                   # Iceberg table data files (DWH layer)
    ├── fact/
    │   ├── FACT_VU_AN/
    │   └── FACT_PHIEN_TOA/
    └── dim/
        ├── DIM_CANBO/
        └── DIM_DON_VI/
```

#### 4.2 Luồng ghi vào MinIO

**Option A — Kafka S3 Sink Connector (đơn giản, ít latency):**
```
Kafka topic → Kafka Connect S3 Sink → MinIO/raw/<TABLE>/
```
- Tự động flush theo time (5 phút) hoặc record count
- File format: Parquet + Snappy compression
- Không cần code custom

**Option B — Flink/Spark Streaming (linh hoạt hơn):**
```
Kafka topic → Flink FileSystem Sink → MinIO/raw/<TABLE>/
```
- Có thể validate sơ bộ trước khi ghi
- Micro-batch hoặc continuous mode

#### 4.3 Nội dung lưu trữ

| Dữ liệu | Mô tả | Location |
|---|---|---|
| CDC Delta | INSERT/UPDATE/DELETE events với before/after | `raw/db_change/<TABLE>/` |
| Before/After Image | Giá trị cột trước và sau thay đổi | Embedded trong Parquet row |
| SCN | System Change Number từ Oracle | Cột `_scn` trong schema |
| Commit timestamp | Thời điểm commit trên Oracle | Cột `_commit_ts` |
| Audit metadata | Kafka offset, partition, topic | Cột `_kafka_offset`, `_partition` |

#### 4.4 So sánh Oracle Staging vs MinIO

| Tiêu chí | Oracle Staging (cũ) | MinIO (mới) |
|---|---|---|
| Chi phí | Cao (Oracle license) | Thấp (open source) |
| Scale | Vertical (tăng CPU/RAM) | Horizontal (thêm node) |
| Format | Row-based (SQL table) | Columnar (Parquet) |
| S3 compatibility | Không | Có — dùng được mọi connector |
| Spark integration | JDBC (chậm hơn) | Native S3A (nhanh hơn) |
| Immutability | Không (UPDATE được) | Có (append-only) |
| ACID | Có | Không (cần Iceberg nếu cần ACID) |
| Reconciliation | SQL query trực tiếp | Spark job đọc Parquet |

---

### Layer 5 — Processing: Apache Spark / Apache Flink

| Thuộc tính | Giá trị |
|---|---|
| Công nghệ | Apache Spark 3.x / Apache Flink |
| Input | MinIO `raw/` (Parquet/Avro via S3A) |
| Output | MinIO `warehouse/` (Iceberg tables) |
| Spark config | `spark.hadoop.fs.s3a.endpoint=http://minio:9000` |

**Xử lý:**
1. Đọc Parquet files từ `minio://raw/<TABLE>/` qua S3A connector
2. Data cleansing, standardization, business rules
3. Deduplication & merge (dùng Iceberg MERGE INTO)
4. Data enrichment — join với dimension tables
5. Write vào Iceberg tables tại `minio://warehouse/`

**Spark → MinIO config:**
```properties
spark.hadoop.fs.s3a.endpoint          = http://minio-service:9000
spark.hadoop.fs.s3a.access.key        = <ACCESS_KEY>
spark.hadoop.fs.s3a.secret.key        = <SECRET_KEY>
spark.hadoop.fs.s3a.path.style.access = true
spark.hadoop.fs.s3a.impl              = org.apache.hadoop.fs.s3a.S3AFileSystem
```

---

### Layer 6 — Core DWH: Hive + Apache Iceberg (trên MinIO)

| Thuộc tính | Giá trị |
|---|---|
| Công nghệ | Apache Hive Metastore + Apache Iceberg |
| Underlying storage | **MinIO** (S3-compatible) |
| Catalog | Hive Metastore hoặc Iceberg REST Catalog |
| Warehouse URI | `s3a://warehouse/` (trỏ vào MinIO bucket) |

**MinIO làm storage cho Iceberg:**
- Data files (Parquet): `minio://warehouse/<table>/data/`
- Metadata files: `minio://warehouse/<table>/metadata/`
- Snapshots, manifests: lưu cùng bucket

**Mô hình dữ liệu:**
- **Fact tables**: sự kiện nghiệp vụ (vụ án, phiên tòa, phán quyết)
- **Dimension tables**: SCD Type 2 — lưu lịch sử thay đổi thực thể
- **Snapshot tables**: chụp trạng thái theo kỳ báo cáo

**Capabilities:**
| Tính năng | Chi tiết |
|---|---|
| ACID transactions | Concurrent Spark writes — no dirty reads |
| Schema evolution | ADD/RENAME COLUMN không break downstream |
| Time travel | `SELECT ... AS OF TIMESTAMP '2026-01-01'` |
| Partitioning | Theo ngày, năm, mã tòa — tối ưu scan |
| File compaction | `OPTIMIZE` giảm số file nhỏ |

---

### Layer 7 — Query: Trino

| Thuộc tính | Giá trị |
|---|---|
| Công nghệ | Trino (Distributed SQL Engine) |
| Catalog | Iceberg catalog trỏ vào Hive Metastore |
| Storage | Đọc Parquet files từ **MinIO** qua S3A |
| Interface | JDBC (port 8080), REST HTTP API |

**Trino → MinIO config:**
```properties
hive.s3.endpoint           = http://minio-service:9000
hive.s3.aws-access-key     = <ACCESS_KEY>
hive.s3.aws-secret-key     = <SECRET_KEY>
hive.s3.path-style-access  = true
```

**Capabilities:**
- MPP execution — query song song trên nhiều worker nodes
- Federation: JOIN Iceberg DWH + Oracle OLTP trong 1 SQL (nếu cần)
- Cost-based optimizer tự động chọn join strategy
- Ad-hoc SQL cho analyst không cần DBA

---

### Layer 8 — Serving & Presentation

#### 8a. Web Portal
- Tra cứu báo cáo, drill-down, data submission
- Kết nối Trino qua JDBC
- Authentication / authorization

#### 8b. Backend API
- REST endpoints, JWT/OAuth2
- Business logic layer
- Rate limiting, caching

#### 8c. JasperReports
- 80 mẫu báo cáo chuẩn
- Export PDF / Excel
- Scheduled reporting (cron-based)
- Kết nối Trino qua JDBC

#### 8d. Superset *(Optional)*
- Self-service BI, dashboards
- Kết nối Trino qua SQLAlchemy
- Ad-hoc analytics nội bộ

---

## 3. Luồng dữ liệu end-to-end

| Bước | Từ | Tới | Giao thức / Format | Latency target |
|---|---|---|---|---|
| 1 | Oracle OLTP | Debezium | LogMiner / Redo log tail | < 1s |
| 2 | Debezium | Kafka | Kafka Connect API (JSON) | < 200ms |
| 3 | Kafka | MinIO `raw/` | S3 Sink Connector (Parquet) | < 5 phút (flush interval) |
| 4 | MinIO `raw/` | Spark / Flink | S3A read (Parquet columnar) | Batch: minutes / Stream: seconds |
| 5 | Spark / Flink | MinIO `warehouse/` (Iceberg) | Iceberg ACID commit | At commit |
| 6 | Iceberg (MinIO) | Trino | Iceberg catalog + S3A scan | < 2s (dashboard) |
| 7 | Trino | Serving layer | JDBC result set | < 3s (standard report) |

---

## 4. Replay & Lineage

Ba lớp phối hợp đảm bảo khả năng replay và trace end-to-end:

```
Oracle SCN  →  Kafka Offset  →  MinIO file path  →  Iceberg Snapshot ID
    └─────────────────────────────────────────────────────────────────┘
                        End-to-end lineage
```

| Lớp | Lưu trữ gì | Khả năng |
|---|---|---|
| Kafka | Raw CDC event stream (offset-based) | Replay từ bất kỳ offset/timestamp |
| MinIO `raw/` | Parquet files với SCN + commit_ts | Reprocess từ raw files bất kỳ lúc nào |
| Iceberg | Immutable snapshots (snapshot ID) | Time-travel query tại snapshot bất kỳ |

---

## 5. Scalability

| Thành phần | Scale Axis | Cơ chế |
|---|---|---|
| Kafka | Ingestion throughput | Thêm partitions, tăng consumer group parallelism |
| MinIO | Storage capacity | Thêm node vào MinIO cluster (erasure coding) |
| Spark / Flink | Processing throughput | Thêm executors / task slots |
| Trino | Query concurrency | Thêm worker nodes |
| Iceberg | Scan performance | Partitioning, Zorder, file compaction |
| Web Portal / API | HTTP concurrency | Horizontal pod scaling (Kubernetes HPA) |

---

## 6. Infrastructure Stack tổng thể

```
┌─────────────────────────────────────────────────────────────────┐
│                     Kubernetes / Docker Compose                  │
│                                                                   │
│  ┌──────────┐  ┌──────────┐  ┌───────────────────────────────┐  │
│  │ Debezium │  │  Kafka   │  │          MinIO Cluster        │  │
│  │ Connect  │  │ Cluster  │  │  (raw/ · validated/ · wh/)    │  │
│  └──────────┘  └──────────┘  └───────────────────────────────┘  │
│                                        │ S3A                      │
│  ┌─────────────────────────────────────▼─────────────────────┐   │
│  │              Spark Cluster / Flink Cluster                 │   │
│  └─────────────────────────────────────┬─────────────────────┘   │
│                                        │ Iceberg Write            │
│  ┌──────────────┐  ┌───────────────────▼─────────────────────┐   │
│  │Hive Metastore│◄─│        MinIO — Iceberg warehouse/        │   │
│  └──────┬───────┘  └─────────────────────────────────────────┘   │
│         │ catalog                      │ S3A scan                 │
│  ┌──────▼───────────────────────────────────────────────────┐    │
│  │                      Trino Cluster                        │    │
│  └──────────────────────────────┬───────────────────────────┘    │
│                    JDBC          │                                 │
│  ┌──────────┐  ┌─────────┐  ┌───▼──────────┐  ┌─────────────┐  │
│  │Web Portal│  │Backend  │  │JasperReports │  │  Superset   │  │
│  │          │  │API      │  │(80 reports)  │  │  (optional) │  │
│  └──────────┘  └─────────┘  └──────────────┘  └─────────────┘  │
└─────────────────────────────────────────────────────────────────┘
```

---

## 7. Key Decisions & Trade-offs

### 7.1 Tại sao MinIO thay Oracle Staging?

| Yếu tố | Oracle Staging | MinIO |
|---|---|---|
| Licensing | Oracle license (đắt) | Open source (free) |
| Storage cost | Expensive (block storage) | Cheap (object storage) |
| Scale model | Vertical | Horizontal |
| Spark perf | JDBC (row-by-row) | S3A + Parquet (columnar, parallel) |
| Data format | SQL rows | Parquet (columnar, compressed) |
| Ecosystem | Oracle only | S3-compatible — tất cả tools |
| Immutability | Không | Có (audit-friendly) |

### 7.2 Trade-offs cần lưu ý

- **Mất SQL reconciliation trực tiếp**: Oracle Staging cho phép viết SQL phức tạp để reconcile; MinIO cần Spark job thay thế → cần thiết kế reconciliation job riêng.
- **Eventual consistency**: MinIO không có ACID ở file level → dùng Iceberg nếu cần ACID trên raw layer.
- **Latency tăng nhẹ**: Kafka S3 Sink mặc định flush theo batch (5 phút) → raw data có độ trễ ngắn hơn Oracle JDBC insert. Có thể giảm bằng cách tăng flush frequency.
- **Small files problem**: Cần Iceberg OPTIMIZE hoặc compaction job định kỳ để tránh quá nhiều file nhỏ trong MinIO.

---

## 8. Monitoring & Operations

| Component | Metric cần theo dõi | Tool |
|---|---|---|
| Debezium | Lag (SCN gap), connector status | Kafka Connect JMX |
| Kafka | Consumer lag per topic/partition | Kafka UI / Prometheus |
| MinIO | Bucket size, I/O throughput, disk usage | MinIO Console / Grafana |
| Spark / Flink | Job duration, record throughput, failures | Spark UI / Flink Dashboard |
| Iceberg | Snapshot count, file count, compaction lag | Iceberg REST API |
| Trino | Query duration, queue depth, worker health | Trino UI / JMX |

---

*Tài liệu này mô tả kiến trúc version 2.0 với MinIO thay thế Oracle Staging làm lớp lưu trữ trung gian.*
