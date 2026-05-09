# Kiến trúc Hệ thống Data Pipeline / Lakehouse — Tòa án

Phiên bản cập nhật: thay **Debezium** bằng **Oracle GoldenGate (OGG)**; tầng **Staging chỉ sử dụng MinIO**; dữ liệu lakehouse được tổ chức theo mô hình **Bronze / Silver / Gold**.

---

## 1. Executive Summary

Mục tiêu của kiến trúc là xây dựng nền tảng dữ liệu báo cáo thống kê có khả năng đồng bộ gần thời gian thực từ các CSDL nghiệp vụ Oracle, lưu trữ tập trung trên MinIO, xử lý theo mô hình lakehouse, và phục vụ báo cáo qua Trino, API, JasperReports, Superset và Portal.

Thiết kế mới loại bỏ Oracle Staging truyền thống và không dùng Debezium trong luồng chính. Oracle GoldenGate đảm nhiệm CDC từ Oracle redo/archive logs. GoldenGate for Big Data ghi dữ liệu thay đổi vào MinIO. MinIO trở thành vùng dữ liệu dùng chung duy nhất cho staging, raw, validated và warehouse.

Giá trị chính:

- Giảm phụ thuộc Oracle staging/DWH làm vùng đệm.
- Tận dụng OGG, phù hợp yêu cầu trong `YEUCAU.txt`.
- Chuẩn hóa dữ liệu theo Bronze / Silver / Gold.
- Tăng khả năng replay, audit, lineage và mở rộng cho Lakehouse, IoC, Fujitsu hoặc hệ thống tích hợp tương lai.
- Tách rõ ingestion, storage, processing, serving, governance và security.

---

## 2. Target Architecture Overview

```text
Oracle OLTP
    |
    | Redo / Archive Logs
    v
Oracle GoldenGate Extract
    |
    | Local Trail / Remote Trail
    v
Oracle GoldenGate Distribution / Receiver Service
    |
    | OGG Trail over WebSocket / HTTPS
    v
GoldenGate for Big Data Replicat
    |
    | File Writer Handler + S3 Event Handler
    | JSON / Avro / Parquet files over S3-compatible API
    v
MinIO Lakehouse Storage
    |
    +--> Bronze: immutable CDC/raw events
    +--> Silver: cleaned, standardized, conformed data
    +--> Gold: FACT / DIM / KPI / reporting marts
    |
    v
Spark / Flink Processing
    |
    | Iceberg Write API
    v
Apache Iceberg Tables on MinIO
    |
    | Hive Metastore or Iceberg REST Catalog
    v
Trino
    |
    +--> Backend API / Portal
    +--> JasperReports
    +--> Superset
    +--> Future systems / IoC / integrations
```

Kafka không còn là thành phần bắt buộc trong luồng chính. Nếu sau này cần event fan-out real-time cho nhiều consumer, có thể bổ sung OGG Kafka Handler như một nhánh optional.

---

## 3. Đánh giá Kiến trúc Mới

### 3.1 Điểm mạnh

| Hạng mục | Đánh giá |
|---|---|
| Phù hợp yêu cầu | OGG thay Debezium, phù hợp `YEUCAU.txt`. |
| Staging đơn giản hơn | Không còn Oracle Staging; MinIO là vùng STG/lakehouse duy nhất. |
| Chi phí lưu trữ | Object storage rẻ hơn Oracle DB cho staging lịch sử và raw data. |
| Replay và audit | Bronze giữ CDC event, SCN, commit timestamp, trail metadata, file path. |
| Mở rộng | MinIO, Spark/Flink, Iceberg và Trino scale ngang. |
| Lakehouse chuẩn | Bronze/Silver/Gold rõ trách nhiệm, chất lượng, quyền truy cập. |

### 3.2 Điểm cần kiểm soát

| Rủi ro | Mức độ | Tác động | Giảm thiểu |
|---|---:|---|---|
| OGG Big Data ghi file nhỏ quá nhiều | Cao | Trino/Spark query chậm, metadata Iceberg phình to | Cấu hình file roll hợp lý, compaction định kỳ |
| Ghi trực tiếp OGG vào MinIO phụ thuộc S3 compatibility | Trung bình | Có thể cần kiểm thử kỹ với MinIO endpoint/path-style | PoC OGG S3 Handler với MinIO trước khi chốt |
| Không có Kafka buffer | Trung bình | Ít linh hoạt nếu nhiều streaming consumer | Giữ OGG trail retention đủ dài; Kafka là optional branch |
| At-least-once replication | Cao | Có thể duplicate CDC event | Deduplicate bằng source table + primary key + SCN + operation |
| Schema evolution | Cao | DDL source có thể phá downstream | Bắt DDL metadata, schema registry/catalog, review migration |
| Security dữ liệu tư pháp/PII | Rất cao | Rò rỉ dữ liệu nhạy cảm | RBAC/RLS/CLS, masking, encryption, audit bắt buộc |

Kết luận: kiến trúc mới hợp lý hơn với yêu cầu sử dụng OGG và MinIO STG. Tuy nhiên cần PoC kỹ phần GoldenGate for Big Data ghi vào MinIO, vì đây là điểm tích hợp quan trọng nhất.

---

## 4. Chi tiết Kiến trúc Theo Layer

## Layer 1 — Source: Oracle OLTP

| Thuộc tính | Giá trị |
|---|---|
| Công nghệ | Oracle Database |
| Vai trò | Hệ thống nghiệp vụ nguồn, single source of truth |
| Dữ liệu | Hồ sơ vụ án, phiên tòa, phán quyết, cán bộ, đơn vị, danh mục |
| CDC source | Redo logs + Archive logs |
| Đọc bởi | Oracle GoldenGate Extract |

Yêu cầu cấu hình:

- Bật supplemental logging cho các bảng cần CDC.
- Archive log retention phải đủ dài để OGG có thể recover khi lag.
- Xác định primary key/business key cho từng bảng.
- Tách user OGG riêng, cấp quyền tối thiểu.
- Theo dõi tác động lên source qua OGG lag, redo generation rate, archive log growth.

---

## Layer 2 — CDC: Oracle GoldenGate

| Thành phần | Vai trò |
|---|---|
| OGG Extract | Đọc committed change từ Oracle redo/archive logs |
| Local Trail | Lưu CDC trail tại source side |
| Distribution Service | Phân phối trail sang target deployment |
| Receiver Service | Nhận trail ở target side |
| Remote Trail | Lưu trail tại target side để replay/recover |
| Replicat for Big Data | Chuyển trail thành file/event để ghi vào MinIO |

### Giao thức kết nối

| Kết nối | Giao thức/cơ chế |
|---|---|
| Oracle -> OGG Extract | Oracle redo/archive log mining |
| Extract -> Local Trail | OGG trail file nội bộ |
| Distribution -> Receiver | WebSocket / HTTPS trong OGG Microservices |
| Receiver -> Remote Trail | OGG trail file |
| Replicat -> MinIO | S3-compatible API qua GoldenGate Big Data S3 Event Handler |

### Metadata cần giữ

Mỗi record CDC cần có:

- Source schema
- Source table
- Operation: insert/update/delete
- Primary key/business key
- Before image nếu có
- After image
- Oracle SCN
- Commit timestamp
- OGG trail name
- OGG trail sequence
- OGG RBA
- Ingest timestamp
- Target file path trên MinIO

---

## Layer 3 — MinIO Staging / Lakehouse Storage

MinIO là tầng STG duy nhất. Không dùng Oracle Staging làm vùng đệm chính.

### 3.1 Bucket layout khuyến nghị

```text
minio/
├── bronze/
│   ├── oracle/
│   │   ├── <schema>/
│   │   │   ├── <table>/
│   │   │   │   └── year=YYYY/month=MM/day=DD/hour=HH/
│   │   │   │       └── part-<trail>-<seq>-<uuid>.parquet
│   ├── schema_change/
│   ├── audit/
│   └── quarantine/
│
├── silver/
│   ├── ods/
│   │   ├── vu_an/
│   │   ├── phien_toa/
│   │   ├── phan_quyet/
│   │   ├── can_bo/
│   │   └── don_vi/
│   └── history/
│
└── gold/
    ├── marts/
    │   ├── case_mart/
    │   ├── hearing_mart/
    │   └── operation_kpi_mart/
    ├── fact/
    ├── dim/
    └── aggregate/
```

### 3.2 Bronze

| Thuộc tính | Thiết kế |
|---|---|
| Mục đích | Lưu CDC raw/immutable từ OGG |
| Format | Parquet hoặc Avro; ưu tiên Parquet nếu OGG/File Writer hỗ trợ ổn định |
| Chất lượng | Chưa chuẩn hóa nghiệp vụ, nhưng phải đủ metadata kỹ thuật |
| Ghi bởi | GoldenGate for Big Data Replicat |
| Đọc bởi | Spark/Flink validation job |
| Retention | Dài hạn theo yêu cầu audit/replay |
| Quyền truy cập | Chỉ data platform/data engineering |

Bronze không phục vụ trực tiếp cho BI.

### 3.3 Silver

| Thuộc tính | Thiết kế |
|---|---|
| Mục đích | Làm sạch, chuẩn hóa, deduplicate, hợp nhất CDC |
| Format | Iceberg tables trên MinIO |
| Xử lý | Spark/Flink MERGE, SCD, standardization |
| Chất lượng | Đã pass data quality checks |
| Quyền truy cập | Data engineer, data steward, một số analyst có kiểm soát |

Silver chứa ODS/conformed entities:

- `silver.ods_vu_an`
- `silver.ods_phien_toa`
- `silver.ods_phan_quyet`
- `silver.ods_can_bo`
- `silver.ods_don_vi`
- `silver.history_<entity>`

### 3.4 Gold

| Thuộc tính | Thiết kế |
|---|---|
| Mục đích | Dữ liệu phục vụ báo cáo, KPI, API, BI |
| Format | Iceberg tables trên MinIO |
| Model | Star schema: FACT/DIM/aggregate |
| Chất lượng | Certified, có owner, SLA, lineage |
| Quyền truy cập | BI, API, Portal, Superset, JasperReports |

Gold chứa:

- `gold.fact_vu_an`
- `gold.fact_phien_toa`
- `gold.fact_phan_quyet`
- `gold.dim_can_bo`
- `gold.dim_don_vi`
- `gold.dim_thoi_gian`
- `gold.dim_loai_an`
- `gold.agg_kpi_theo_toa`
- `gold.agg_ton_dong_vu_an`

---

## Layer 4 — Processing: Spark / Flink

| Công nghệ | Vai trò |
|---|---|
| Spark | Batch/micro-batch ETL, backfill, compaction, Gold mart build |
| Flink | Optional cho streaming validation/low-latency nếu cần |

### Input / Output

| Job | Input | Output |
|---|---|---|
| Bronze validation | `s3a://bronze/oracle/...` | `s3a://bronze/quarantine/...` hoặc Silver Iceberg |
| CDC merge | Bronze CDC | Silver current/history Iceberg |
| Dimensional build | Silver ODS/history | Gold FACT/DIM |
| Compaction | Small Iceberg files | Optimized Iceberg files |
| DQ scorecard | Silver/Gold tables | DQ result tables |

### Nguyên tắc xử lý CDC

- Idempotent theo khóa: `source_table + primary_key + scn + operation + trail_seq + rba`.
- Không dùng ingest timestamp để xác định thứ tự nghiệp vụ.
- Dùng `commit_ts` và `SCN` để resolve ordering.
- Delete event phải được lưu rõ: `is_deleted`, `deleted_at`, `delete_scn`.
- Update event phải cập nhật current table và history table nếu entity cần SCD2.

---

## Layer 5 — Apache Iceberg DWH

| Thuộc tính | Thiết kế |
|---|---|
| Storage | MinIO |
| Table format | Apache Iceberg |
| Catalog | Chọn một: Hive Metastore hoặc Iceberg REST Catalog |
| Data files | Parquet |
| Metadata | Iceberg metadata, manifests, snapshots |

Khuyến nghị: dùng **Iceberg REST Catalog** nếu muốn kiến trúc hiện đại, API rõ ràng, dễ tích hợp nhiều engine. Dùng **Hive Metastore** nếu cần tương thích rộng và triển khai nhanh.

Tính năng cần dùng:

- ACID table commit
- Time travel
- Snapshot rollback
- Schema evolution
- Partition evolution
- Hidden partitioning
- File compaction
- Orphan file cleanup

---

## Layer 6 — Query Serving: Trino

| Thuộc tính | Giá trị |
|---|---|
| Công nghệ | Trino |
| Connector | Iceberg connector |
| Catalog | Hive Metastore hoặc Iceberg REST Catalog |
| Storage access | S3-compatible access tới MinIO |
| Interface | JDBC, REST HTTP |

Trino phục vụ:

- Backend API
- Portal tra cứu dữ liệu
- JasperReports
- Superset
- Downstream integration

Không cho phép user truy cập trực tiếp Bronze. User-facing schema chỉ nên expose Gold hoặc semantic views.

---

## Layer 7 — Serving & Presentation

### Backend API

- Kết nối Trino qua JDBC/HTTP SQL.
- Cung cấp REST/JSON API.
- Áp dụng business logic, cache, rate limiting.
- Tích hợp OAuth2/OIDC/JWT.
- Công bố OpenAPI/Swagger và test data.

### Portal

Chức năng:

- Phân quyền người dùng cuối.
- Quản lý danh mục báo cáo.
- Quản lý workflow khai thác dữ liệu.
- Tra cứu/truy vấn dữ liệu.
- Quản trị DIM và metadata nghiệp vụ.

### JasperReports

- Dùng cho báo cáo biểu mẫu cố định.
- Kết nối Trino qua JDBC.
- Nên truy vấn Gold aggregate/report tables, không truy vấn raw/Silver phức tạp.

### Superset

- Dùng cho dashboard KPI, phân tích đa chiều, self-service BI.
- Kết nối Trino.
- Chỉ expose certified datasets/KPI views.

---

## 5. Luồng Dữ liệu End-to-End

| Bước | Từ | Tới | Giao thức/cơ chế | Output |
|---|---|---|---|---|
| 1 | Oracle OLTP | OGG Extract | Redo/archive log mining | OGG change records |
| 2 | OGG Extract | Local Trail | OGG trail file | Local trail |
| 3 | Distribution Service | Receiver Service | WebSocket/HTTPS | Remote trail |
| 4 | OGG Big Data Replicat | MinIO Bronze | File Writer + S3 Event Handler | CDC files |
| 5 | Bronze | Spark/Flink | S3A read | Validated records |
| 6 | Spark/Flink | Silver Iceberg | Iceberg Write API | Clean ODS/history |
| 7 | Spark/Flink | Gold Iceberg | Iceberg Write API | FACT/DIM/KPI marts |
| 8 | Trino | Iceberg/MinIO | Iceberg connector + S3 | SQL result |
| 9 | API/BI/Portal | Trino | JDBC/HTTP SQL | Reports/API response |

Replay chain:

```text
Oracle SCN
  -> OGG Trail + RBA
  -> MinIO Bronze file path
  -> Iceberg Snapshot ID
  -> Trino query/report/dashboard
```

---

## 6. Data Modeling Design

### 6.1 Silver model

Silver nên theo mô hình ODS/conformed:

- Một bảng current cho trạng thái mới nhất.
- Một bảng history cho thay đổi theo thời gian nếu cần audit.
- Chuẩn hóa mã tòa, mã cán bộ, mã loại án, trạng thái xử lý.
- Resolve duplicate CDC events.

### 6.2 Gold model

Gold dùng dimensional modeling.

| Bảng | Loại | Grain |
|---|---|---|
| `fact_vu_an` | Fact | Một dòng theo vụ án hoặc sự kiện vòng đời vụ án |
| `fact_phien_toa` | Fact | Một dòng theo phiên tòa |
| `fact_phan_quyet` | Fact | Một dòng theo phán quyết |
| `dim_can_bo` | Dimension SCD2 | Một version cán bộ |
| `dim_don_vi` | Dimension SCD2 | Một version đơn vị/tòa |
| `dim_thoi_gian` | Dimension | Một dòng theo ngày |
| `dim_loai_an` | Dimension | Một loại án/danh mục |

### 6.3 Partitioning

| Layer | Partition khuyến nghị |
|---|---|
| Bronze | `source_table`, `year`, `month`, `day`, `hour` |
| Silver | Theo entity + ngày cập nhật hoặc ngày nghiệp vụ |
| Gold fact | Theo kỳ báo cáo/ngày nghiệp vụ |
| Gold aggregate | Theo năm/tháng, mã tòa, cấp tòa |

Tránh partition theo khóa có cardinality quá cao như `MA_VU_AN`.

---

## 7. Orchestration

Airflow là thành phần bắt buộc cho production.

Workflow chính:

```text
check_ogg_lag
  -> detect_new_bronze_files
  -> validate_bronze
  -> merge_to_silver
  -> run_dq_checks
  -> build_gold_marts
  -> publish_dataset
  -> run_compaction
  -> update_catalog_lineage
```

Yêu cầu:

- Retry có kiểm soát.
- Backfill theo ngày hoặc SCN range.
- SLA theo bảng/report.
- Alert khi OGG lag, file không sinh, DQ fail, Gold quá hạn.
- Dev/staging/prod tách bucket, catalog, secret và job config.

---

## 8. Data Quality Framework

| Nhóm kiểm tra | Ví dụ |
|---|---|
| Schema | Cột bắt buộc tồn tại, kiểu dữ liệu hợp lệ |
| Null | Primary key, SCN, commit timestamp không null |
| Duplicate | Không trùng `table + pk + scn + op + rba` |
| Freshness | Gold không trễ quá SLA |
| Volume | Số bản ghi tăng/giảm bất thường theo ngày/tòa |
| Referential | Phiên tòa phải thuộc vụ án hợp lệ |
| Business rule | Ngày kết thúc không trước ngày thụ lý |
| Delete handling | Delete event được phản ánh đúng vào current/history |

Record lỗi đi vào:

```text
s3://bronze/quarantine/<table>/year=YYYY/month=MM/day=DD/
```

DQ result nên lưu thành bảng:

- `dq.result`
- `dq.scorecard`
- `dq.failed_records`

---

## 9. Security & Governance

| Hạng mục | Thiết kế |
|---|---|
| IAM | Tích hợp IdP qua OAuth2/OIDC |
| Service account | OGG, Spark, Trino, Airflow, Superset dùng account riêng |
| MinIO policy | Tách quyền theo bucket/layer |
| Trino access | RBAC theo catalog/schema/table |
| Row-level security | Lọc theo tòa/đơn vị/thẩm quyền |
| Column-level security | Ẩn/mask PII, thông tin nhạy cảm |
| Encryption at rest | MinIO SSE/KMS, encrypted catalog DB |
| Encryption in transit | TLS cho OGG, MinIO, Trino, API |
| Secrets | Vault/KMS, không hardcode key |
| Audit | Log truy cập dữ liệu, admin action, policy change |
| Classification | Public/Internal/Confidential/Restricted |

Bronze mặc định là restricted. Gold mới là lớp phục vụ người dùng.

---

## 10. Metadata, Catalog & Lineage

Khuyến nghị dùng OpenMetadata hoặc DataHub.

Metadata cần quản lý:

- Technical metadata: schema, table, partition, snapshot, file count.
- Operational metadata: OGG trail, SCN range, Airflow run id, row count.
- Business metadata: định nghĩa chỉ tiêu, glossary, owner.
- Security metadata: classification, masking policy, access policy.
- Lineage: Oracle table -> OGG trail -> MinIO Bronze -> Silver -> Gold -> Trino -> report/API.

---

## 11. Observability & Monitoring

| Component | Metric |
|---|---|
| Oracle | redo generation, archive log usage |
| OGG Extract | lag, checkpoint, abend status |
| OGG Distribution/Receiver | trail shipping lag, path status |
| OGG Replicat Big Data | apply lag, file roll rate, error/discard count |
| MinIO | bucket size, object count, I/O, disk health |
| Spark/Flink | job duration, failed tasks, throughput |
| Iceberg | snapshot count, manifest count, small file count |
| Trino | query duration, queue depth, failed queries |
| Airflow | DAG status, SLA miss, retry count |
| DQ | failed checks, freshness, scorecard |

Alert bắt buộc:

- OGG lag vượt SLA.
- Không có file Bronze mới trong khoảng thời gian dự kiến.
- DQ critical fail.
- Gold publish thất bại.
- Trino query queue cao.
- MinIO disk usage cao.

---

## 12. Cost & Performance Optimization

| Vấn đề | Khuyến nghị |
|---|---|
| File nhỏ từ OGG | Cấu hình file roll interval/max size hợp lý |
| Query chậm | Gold aggregate tables, partition pruning, sort order |
| Iceberg metadata lớn | Expire snapshots, rewrite manifests, remove orphan files |
| Storage tăng nhanh | Lifecycle policy theo layer |
| Backfill tốn compute | Tách compute pool cho backfill |
| BI concurrency cao | Trino resource groups, cache API/report |

Compaction nên chạy định kỳ:

- Bronze: gom file nhỏ theo table/date.
- Silver/Gold: optimize theo partition báo cáo.
- Iceberg: snapshot expiration và orphan cleanup.

---

## 13. Failure Handling & DR

| Failure | Cách xử lý |
|---|---|
| OGG Extract down | Restart từ checkpoint; đảm bảo archive logs chưa bị purge |
| Trail shipping lỗi | Distribution/Receiver retry; kiểm tra network/TLS |
| Replicat ghi MinIO lỗi | Retry, giữ remote trail, ghi discard/error |
| MinIO lỗi node/disk | Erasure coding, replication, backup/restore test |
| Spark job fail | Airflow retry, idempotent merge |
| DQ fail | Block Gold publish nếu critical |
| Trino overload | Resource group, scale worker, giới hạn ad-hoc query |
| Sai dữ liệu Gold | Iceberg rollback/time travel |

Mục tiêu khuyến nghị ban đầu:

- Bronze RPO: <= 15 phút.
- Gold freshness SLA: theo từng báo cáo.
- Trino serving RTO: <= 2 giờ.
- Full restore RTO: 4-24 giờ tùy criticality.

---

## 14. Infrastructure Stack Tổng thể

```text
Runtime:
  - Kubernetes for production
  - Docker Compose only for local testing

CDC:
  - Oracle GoldenGate Microservices
  - GoldenGate for Big Data

Storage:
  - MinIO distributed cluster
  - Buckets: bronze, silver, gold

Processing:
  - Apache Spark
  - Apache Flink optional

Lakehouse:
  - Apache Iceberg
  - Hive Metastore or Iceberg REST Catalog

Query:
  - Trino

Serving:
  - Backend API
  - Portal
  - JasperReports
  - Superset

Orchestration:
  - Apache Airflow

Governance:
  - OpenMetadata or DataHub

Monitoring:
  - Prometheus
  - Grafana
  - Logs/alerting

Security:
  - IdP OAuth2/OIDC
  - Vault/KMS
  - TLS
  - RBAC/RLS/CLS/masking
```

---

## 15. Key Decisions

### 15.1 Debezium bị thay bằng OGG

| Tiêu chí | Debezium | OGG |
|---|---|---|
| Phù hợp yêu cầu `YEUCAU.txt` | Không | Có |
| Oracle CDC maturity | Tốt | Rất mạnh, enterprise-grade |
| License | Open source | Commercial |
| Vận hành | Kafka Connect-centric | OGG Microservices-centric |
| Target MinIO | Qua Kafka/S3 Sink hoặc custom | Qua GoldenGate Big Data File Writer + S3 Handler |
| Khuyến nghị | Không dùng trong luồng chính | Dùng làm CDC chuẩn |

### 15.2 STG chỉ dùng MinIO

Oracle Staging không còn là vùng đệm chính. MinIO đảm nhiệm:

- Raw CDC landing.
- Bronze immutable storage.
- Silver standardized data.
- Gold reporting marts.
- Iceberg warehouse storage.

### 15.3 Kafka là optional

Kafka chỉ nên thêm nếu:

- Cần nhiều real-time consumers độc lập.
- Cần publish event cho hệ thống khác.
- Cần stream processing fan-out ngoài lakehouse.

Không đưa Kafka vào MVP nếu mục tiêu chính là CDC -> MinIO -> Lakehouse -> BI.

---

## 16. Recommended Next Steps

1. PoC OGG Big Data Replicat ghi vào MinIO qua S3-compatible endpoint.
2. Chuẩn hóa CDC envelope gồm SCN, commit timestamp, trail sequence, RBA, operation, before/after.
3. Tạo bucket `bronze`, `silver`, `gold` trên MinIO.
4. Xây Spark job đầu tiên: Bronze CDC -> Silver ODS cho bảng `VU_AN`.
5. Tạo Gold mart đầu tiên: `fact_vu_an`, `dim_don_vi`, `dim_thoi_gian`.
6. Kết nối Trino đọc Iceberg Gold.
7. Kết nối JasperReports/Superset qua Trino.
8. Bổ sung Airflow orchestration, DQ checks, lineage và monitoring.

---

## 17. Tài liệu Tham khảo

- Oracle GoldenGate Microservices Architecture: https://docs.oracle.com/en/middleware/goldengate/core/23/coredoc/overview-oracle-goldengate-microservices-architecture.html
- Oracle GoldenGate Microservices Components: https://docs.oracle.com/en/middleware/goldengate/core/23/coredoc/overview-components-oracle-goldengate-microservices-architecture.html
- Oracle GoldenGate for Big Data File Writer Handler: https://docs.oracle.com/en/middleware/goldengate/big-data/19.1/gadbd/using-file-writer-handler.html
- Oracle GoldenGate for Big Data S3 Event Handler: https://docs.oracle.com/en/database/goldengate/big-data/26/gadbd/amazon-s3.html
- Apache Iceberg: https://iceberg.apache.org/
- Trino Iceberg Connector: https://trino.io/docs/current/connector/iceberg.html
- MinIO Documentation: https://min.io/docs/minio/container/index.html
