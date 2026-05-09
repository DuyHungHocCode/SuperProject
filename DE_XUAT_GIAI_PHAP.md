# Đề xuất Giải pháp: Nền tảng Dữ liệu Lakehouse Báo cáo Thống kê Tòa án

**Phiên bản:** 1.0
**Phạm vi:** Đồng bộ CDC từ Oracle OLTP → Lưu trữ tập trung MinIO → Xử lý Lakehouse (Bronze/Silver/Gold) → Phục vụ truy vấn qua Trino cho API, Portal, JasperReports, Superset.

---

## 1. Sơ đồ kiến trúc (High-level Architecture)

Hệ thống tổ chức theo bốn vùng chức năng tách biệt: **Source → Ingestion (CDC) → Storage (Lakehouse Layers) → Processing & Serving**. Dữ liệu chỉ di chuyển một chiều từ trái sang phải; mọi vùng đều có khả năng replay và truy vết ngược về SCN nguồn.

### 1.1 Mô tả luồng dữ liệu

| Giai đoạn | Thành phần | Cơ chế | Đầu ra |
|---|---|---|---|
| Source | Oracle OLTP | Redo/Archive log mining | Committed change records |
| Ingestion | Oracle GoldenGate (Extract → Distribution → Receiver → Replicat for Big Data) | OGG Trail qua WebSocket/HTTPS, S3 Event Handler | CDC files (Parquet/Avro) |
| Storage – Bronze | MinIO bucket `bronze/` | Object PUT qua S3-compatible API | Raw immutable CDC events |
| Storage – Silver | Iceberg tables trên MinIO `silver/` | Spark/Flink MERGE, dedup, SCD | ODS/conformed entities |
| Storage – Gold | Iceberg tables trên MinIO `gold/` | Spark dimensional build | FACT/DIM/Aggregate marts |
| Serving | Trino + Hive Metastore / Iceberg REST Catalog | JDBC/HTTP SQL, Iceberg connector | API, Portal, JasperReports, Superset |

### 1.2 Mã Mermaid

```mermaid
flowchart LR
    subgraph SRC["Source Layer"]
        ORA[("Oracle OLTP<br/>Redo / Archive Logs")]
    end

    subgraph ING["Ingestion Layer - Oracle GoldenGate"]
        EXT["OGG Extract"]
        TRAIL_L["Local Trail"]
        DIST["Distribution Service"]
        RECV["Receiver Service"]
        TRAIL_R["Remote Trail"]
        REP["Replicat for Big Data<br/>File Writer + S3 Handler"]
    end

    subgraph STG["Storage Layer - MinIO Lakehouse"]
        BRONZE[("Bronze<br/>Raw CDC<br/>Parquet/Avro")]
        SILVER[("Silver<br/>Cleansed / Conformed<br/>Iceberg")]
        GOLD[("Gold<br/>FACT / DIM / KPI<br/>Iceberg")]
    end

    subgraph PROC["Processing"]
        SPARK["Apache Spark / Flink<br/>Validation, MERGE, SCD, Build Mart"]
    end

    subgraph CAT["Catalog & Metadata"]
        META["Hive Metastore / Iceberg REST Catalog"]
    end

    subgraph SERVE["Serving Layer"]
        TRINO["Trino<br/>Iceberg Connector"]
        API["Backend API / Portal"]
        JR["JasperReports"]
        SS["Superset"]
    end

    ORA -->|Redo/Archive Mining| EXT
    EXT --> TRAIL_L --> DIST
    DIST -->|WebSocket / HTTPS| RECV --> TRAIL_R --> REP
    REP -->|S3-compatible API| BRONZE

    BRONZE -->|Validate + Merge| SPARK
    SPARK -->|Iceberg Write API| SILVER
    SPARK -->|Dimensional Build| GOLD

    SILVER -.->|Schema / Snapshot| META
    GOLD -.->|Schema / Snapshot| META

    META --> TRINO
    GOLD --> TRINO
    TRINO --> API
    TRINO --> JR
    TRINO --> SS
```

---

## 2. Chi tiết các lớp dữ liệu (Medallion Architecture)

Hệ thống áp dụng mô hình Medallion chuẩn ba tầng. Mỗi tầng có ranh giới chất lượng, định dạng và quyền truy cập riêng biệt.

### 2.1 Bronze – Raw / Immutable

- **Nhiệm vụ kỹ thuật:** Tiếp nhận và lưu bất biến toàn bộ CDC event do GoldenGate for Big Data ghi xuống. Là "system of record" của mọi thay đổi dữ liệu nguồn.
- **Định dạng:** Parquet (ưu tiên) hoặc Avro; partition theo `source_table / year / month / day / hour`.
- **Metadata bắt buộc:** `source_schema`, `source_table`, `operation (I/U/D)`, `primary_key`, `before_image`, `after_image`, `oracle_scn`, `commit_ts`, `trail_name`, `trail_seq`, `rba`, `ingest_ts`.
- **Đặc tính:** Append-only, không sửa đổi sau khi ghi; phục vụ replay, audit và backfill.
- **Quyền truy cập:** Chỉ Data Engineering. **Không expose ra BI hay người dùng cuối.**

### 2.2 Silver – Cleansed / Integrated

- **Nhiệm vụ kỹ thuật:** Làm sạch, chuẩn hóa, deduplicate CDC theo khóa `source_table + pk + scn + op + trail_seq + rba`; áp Slowly Changing Dimension (SCD); giải quyết thứ tự nghiệp vụ bằng `commit_ts` và `SCN`; chuyển trạng thái sang dạng ODS/conformed.
- **Định dạng:** Apache Iceberg trên MinIO.
- **Cấu trúc:** Bảng current (trạng thái mới nhất) và bảng history (lưu vết theo thời gian) cho từng entity nghiệp vụ: `ods_vu_an`, `ods_phien_toa`, `ods_phan_quyet`, `ods_can_bo`, `ods_don_vi`.
- **Chất lượng:** Đã pass Data Quality checks (schema, null, duplicate, referential, business rule). Bản ghi lỗi đẩy về `bronze/quarantine/`.
- **Quyền truy cập:** Data Engineer, Data Steward, một số Analyst có kiểm soát.

### 2.3 Gold – Aggregated / Business-ready

- **Nhiệm vụ kỹ thuật:** Mô hình hóa theo dimensional model (star schema) phục vụ KPI, báo cáo và API. Tính toán các bảng tổng hợp, chỉ tiêu nghiệp vụ tòa án (tồn đọng vụ án, năng suất giải quyết theo tòa, v.v.).
- **Định dạng:** Iceberg tables, partition theo kỳ báo cáo / mã tòa.
- **Cấu trúc:** FACT (`fact_vu_an`, `fact_phien_toa`, `fact_phan_quyet`), DIM (`dim_can_bo` SCD2, `dim_don_vi` SCD2, `dim_thoi_gian`, `dim_loai_an`), Aggregate (`agg_kpi_theo_toa`, `agg_ton_dong_vu_an`).
- **Chất lượng:** Certified, có Data Owner, SLA freshness, lineage đầy đủ.
- **Quyền truy cập:** Backend API, Portal, JasperReports, Superset – qua Trino với RBAC/RLS/CLS.

---

## 3. Danh mục công nghệ và Chức năng (Technology Stack Table)

| Thành phần (Component) | Công nghệ đề xuất | Chức năng chính |
|---|---|---|
| Source Database | Oracle Database (OLTP) | Hệ thống nghiệp vụ nguồn; cung cấp redo/archive logs cho CDC; là single source of truth. |
| Change Data Capture | Oracle GoldenGate Microservices (Extract, Distribution, Receiver) | Khai thác committed changes từ Oracle redo/archive logs; vận chuyển trail an toàn qua WebSocket/HTTPS giữa source và target deployment. |
| CDC → Object Storage Sink | Oracle GoldenGate for Big Data (Replicat + File Writer Handler + S3 Event Handler) | Chuyển trail thành file Parquet/Avro và ghi vào MinIO qua S3-compatible API; quản lý file roll, partition, idempotency. |
| Object Storage / Lakehouse Storage | MinIO (distributed, erasure coding) | Lưu trữ tập trung cho Bronze/Silver/Gold; thay thế Oracle Staging; là lớp lưu trữ duy nhất cho dữ liệu lakehouse. |
| Table Format / Lakehouse Engine | Apache Iceberg | Cung cấp ACID transactions, schema evolution, partition evolution, time travel, snapshot management trên file Parquet. |
| Catalog Service | Iceberg REST Catalog (khuyến nghị) hoặc Hive Metastore | Quản lý metadata Iceberg (schema, snapshot, manifest); cung cấp namespace cho Spark/Trino/Flink. |
| Batch / Micro-batch Processing | Apache Spark (trên Kubernetes) | Validation Bronze, MERGE CDC vào Silver, SCD2, build Gold mart, compaction, backfill. |
| Streaming Processing (optional) | Apache Flink | Streaming validation và low-latency pipeline khi yêu cầu nghiệp vụ cần. |
| Query Engine / Serving SQL | Trino + Iceberg Connector | Truy vấn liên kết trực tiếp Iceberg trên MinIO qua S3; phục vụ JDBC/HTTP SQL cho mọi hệ thống tiêu thụ. |
| Orchestration | Apache Airflow | Lập lịch DAG: detect Bronze → validate → merge Silver → DQ → build Gold → publish → compaction → cập nhật lineage. |
| Data Quality | Spark DQ jobs (Great Expectations / Deequ tùy chọn) | Kiểm tra schema, null, duplicate, freshness, volume, referential, business rule; ghi `dq.result`, `dq.scorecard`, `dq.failed_records`. |
| Metadata & Lineage | OpenMetadata hoặc DataHub | Quản lý technical/business/operational/security metadata; lineage Oracle → OGG → Bronze → Silver → Gold → Trino → report. |
| Backend API | REST API (OAuth2/OIDC/JWT) qua Trino JDBC | Phục vụ ứng dụng nghiệp vụ; áp business logic, cache, rate limiting. |
| Reporting | JasperReports | Báo cáo biểu mẫu cố định trên Gold aggregate tables qua Trino JDBC. |
| BI / Dashboard | Apache Superset | Dashboard KPI, phân tích đa chiều, self-service trên certified Gold datasets. |
| Portal | Web Portal | Phân quyền end-user, quản lý danh mục báo cáo, workflow khai thác, quản trị DIM. |
| Identity & Access | IdP OAuth2/OIDC + RBAC/RLS/CLS trong Trino | Định danh tập trung; phân quyền đến row/column; masking PII. |
| Secrets / Key Management | HashiCorp Vault / KMS | Quản lý credential OGG, MinIO, Trino, Airflow; cấp key cho SSE. |
| Encryption | TLS in-transit + MinIO SSE/KMS at-rest | Bảo mật dữ liệu tư pháp/PII trên đường truyền và lưu trữ. |
| Monitoring & Alerting | Prometheus + Grafana + log/alert stack | Theo dõi OGG lag, file roll, Spark job, Iceberg snapshot, Trino query, MinIO disk; cảnh báo SLA. |
| Runtime / Deployment | Kubernetes (production), Docker Compose (local) | Container orchestration cho Spark, Trino, Airflow, MinIO, OGG Big Data, Catalog, Superset. |

---

## 4. Cơ chế vận hành đặc trưng

Ba cơ chế dưới đây là nền tảng đảm bảo tính đúng đắn, ổn định và khả năng phục hồi của Lakehouse — được cung cấp trực tiếp bởi **Apache Iceberg** trên MinIO.

### 4.1 ACID Transactions

- Mọi thao tác ghi vào bảng Silver/Gold đều thực hiện qua **Iceberg snapshot commit** atomic — toàn bộ thay đổi hoặc thành công hoàn toàn, hoặc bị rollback.
- Spark/Flink dùng `MERGE INTO` trên Iceberg để xử lý CDC: insert/update/delete diễn ra trong cùng một transaction, tránh trạng thái trung gian không nhất quán.
- Hỗ trợ **concurrent writers** (ví dụ Spark batch và compaction job chạy song song) thông qua optimistic concurrency control trên metadata pointer; xung đột được phát hiện và retry tự động.
- Reader (Trino, Superset, API) luôn đọc snapshot đã commit — **không bao giờ thấy dữ liệu nửa vời** kể cả khi job ghi đang chạy.

### 4.2 Schema Enforcement & Evolution

- Iceberg lưu schema ở metadata layer và **từ chối ghi** mọi bản ghi không đúng kiểu, thiếu cột bắt buộc hoặc sai thứ tự — chặn dữ liệu xấu trước khi đi vào Silver/Gold.
- Khi DDL nguồn Oracle thay đổi (thêm cột, đổi kiểu), thay đổi được phát hiện ở Bronze (`bronze/schema_change/`) và áp dụng có kiểm soát qua **schema evolution** của Iceberg: thêm/xóa/đổi tên cột, mở rộng kiểu dữ liệu mà **không cần rewrite toàn bộ file Parquet**.
- Partition spec cũng có thể thay đổi (**partition evolution**) — ví dụ chuyển từ partition theo ngày sang theo giờ — mà dữ liệu cũ vẫn truy vấn được bình thường.
- Cơ chế này loại bỏ rủi ro "schema drift" vốn là nguyên nhân chính làm vỡ pipeline ELT truyền thống.

### 4.3 Time Travel & Snapshot Rollback

- Mỗi commit tạo một **snapshot** với ID và timestamp riêng. Trino có thể truy vấn dữ liệu ở bất kỳ thời điểm trong quá khứ:
  - `SELECT * FROM gold.fact_vu_an FOR TIMESTAMP AS OF TIMESTAMP '2026-05-01 00:00:00'`
  - `SELECT * FROM gold.fact_vu_an FOR VERSION AS OF <snapshot_id>`
- Khi phát hiện sai dữ liệu Gold (do bug pipeline hoặc CDC trùng lặp), Data Engineer có thể **rollback bảng về snapshot trước đó trong vài giây**, không cần restore từ backup.
- Hỗ trợ **audit và đối soát**: tái tạo chính xác báo cáo đã phát hành tại thời điểm bất kỳ — yêu cầu bắt buộc với dữ liệu tư pháp.
- Kết hợp với chuỗi replay end-to-end:

```text
Oracle SCN  →  OGG Trail + RBA  →  MinIO Bronze file path  →  Iceberg Snapshot ID  →  Trino query result
```

  Mọi con số trên dashboard đều có thể truy ngược về bản ghi gốc trong Oracle tại SCN cụ thể.
- Snapshot expiration và orphan file cleanup chạy định kỳ để kiểm soát chi phí metadata và storage.
