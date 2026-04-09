# MASTER PROMPT — Hệ Thống Báo Cáo Thống Kê Tư Pháp (Oracle-Centric)

> **Ngày khởi tạo:** 2026-04-08
> **Phiên bản:** 1.0
> **Phạm vi:** Hệ thống báo cáo thống kê tư pháp cấp quốc gia — Tòa án Nhân dân Tối cao
> **Phân loại:** Dữ liệu Mật / Tối Mật / Tuyệt Mật
> **Tài liệu tham chiếu:**
> - Thiết kế kiến trúc: `docs/superpowers/specs/2026-04-08-reporting-system-redesign.md`
> - SRS chi tiết: `docs/superpowers/specs/2026-04-08-srs-he-thong-bao-cao-thong-ke.md`
> - Sơ đồ Mermaid: `docs/superpowers/specs/2026-04-08-reporting-system-diagrams.md`

---

## Mục lục

1. [Bối cảnh & Mục tiêu](#1-bối-cảnh--mục-tiêu)
2. [Nguyên tắc thiết kế](#2-nguyên-tắc-thiết-kế)
3. [Hạ tầng Server](#3-hạ-tầng-server)
4. [Kiến trúc tổng quan](#4-kiến-trúc-tổng-quan)
5. [Technology Stack](#5-technology-stack)
6. [Cấu trúc thư mục](#6-cấu-trúc-thư-mục)
7. [Pipeline CDC chi tiết](#7-pipeline-cdc-chi-tiết)
8. [Oracle Destination — Serving Layer](#8-oracle-destination--serving-layer)
9. [Bảo mật](#9-bảo-mật)
10. [HA, DR & Backup](#10-ha-dr--backup)
11. [Monitoring & Vận hành](#11-monitoring--vận-hành)
12. [Cấu hình Centralized — `.env`](#12-cấu-hình-centralized--env)
13. [Networking & Port Matrix](#13-networking--port-matrix)
14. [Các luồng dữ liệu](#14-các-luồng-dữ-liệu)
15. [Ràng buộc & Quy tắc bắt buộc](#15-ràng-buộc--quy-tắc-bắt-buộc)
16. [Phased Implementation Order](#16-phased-implementation-order)
17. [So sánh kiến trúc cũ vs mới](#17-so-sánh-kiến-trúc-cũ-vs-mới)
18. [Offline Image Transfer Workflow](#18-offline-image-transfer-workflow)

---

## 1. Bối cảnh & Mục tiêu

### 1.1 Vấn đề

Kiến trúc Data Lakehouse hiện tại (13+ thành phần: Trino, dbt, Airflow, Flink, Hive Metastore, PostgreSQL, MinIO, Kafka, Superset, Schema Registry, Kafka Connect, Zookeeper, GoldenGate) quá phức tạp cho việc:

- **Bàn giao vận hành:** Đội mới cần nắm quá nhiều công nghệ khác nhau
- **Troubleshooting:** Lỗi pipeline khó trace qua nhiều hệ thống
- **Bảo mật:** Phải bảo mật từng hệ thống riêng biệt, dễ bỏ sót
- **Tài nguyên:** 24GB RAM không đủ chạy đồng thời tất cả thành phần

### 1.2 Mục tiêu thiết kế lại

| Mục tiêu | Đo lường |
|---|---|
| **Dễ bàn giao** | Chỉ cần 3 nhóm kỹ năng: Oracle DB, GoldenGate, Kafka |
| **Hiệu suất cao** | Latency source → destination < 30 giây |
| **Bảo mật** | Oracle Label Security + VPD + TDE + Data Guard |
| **Đơn giản hóa** | Từ 13+ thành phần xuống 6 thành phần chính |
| **Dữ liệu liên tục** | CDC near real-time, không có batch window |
| **Quy mô** | 500+ người dùng đồng thời |

### 1.3 Phạm vi

**Trong phạm vi:**
- Kiến trúc pipeline dữ liệu từ Oracle Source → Oracle Destination
- Cấu hình bảo mật đa cấp (Mật/Tối Mật/Tuyệt Mật)
- Serving layer cho BI (Materialized Views, PL/SQL)
- HA/DR với Oracle Data Guard
- Backup/Archive trên MinIO

**Ngoài phạm vi:**
- Chi tiết schema dữ liệu nghiệp vụ (thiết kế ở phase sau)
- Thiết kế dashboard/report cụ thể
- Quy trình nghiệp vụ (approval workflow, period close rules)

---

## 2. Nguyên tắc thiết kế

| # | Nguyên tắc | Giải thích |
|---|---|---|
| 1 | **Oracle-centric** | Tập trung xử lý, bảo mật, scheduling vào Oracle — giảm số lượng công nghệ cần quản lý |
| 2 | **Single Pipeline** | Một luồng dữ liệu duy nhất từ source đến destination — dễ trace, debug, monitor |
| 3 | **Kafka as Buffer** | Kafka chỉ làm buffer trung gian — không xử lý logic, chỉ đảm bảo durability và replay |
| 4 | **Compute at Destination** | Mọi tính toán thống kê (aggregation, KPI) thực hiện trên Oracle Destination — không transform giữa pipeline |
| 5 | **Security by Default** | Bảo mật tích hợp sẵn trong Oracle (Label Security, VPD, TDE) — không phải bolt-on |
| 6 | **Maintainability First** | Mọi quyết định ưu tiên tính dễ vận hành/bàn giao hơn tính năng |

---

## 3. Hạ tầng Server

### 3.1 Server On-premise (Deploy target)

| Thông số | Giá trị |
|---|---|
| OS | Oracle Linux 8.10 |
| CPU | 24 cores |
| RAM | 24 GB |
| Storage | 50 GB (local, mở rộng sau lên ≥2TB cho production) |
| Network | Isolated LAN, **không có internet** |
| Docker | Docker Engine (không phải Docker Desktop) |
| Docker Compose | v2.x (`docker compose` command) |

### 3.2 Oracle Source Database
- Nằm trên **server khác trong cùng LAN**
- Chứa dữ liệu nghiệp vụ từ 100+ tòa án (quản lý vụ án, hồ sơ, phiên xử)
- Kết nối qua Oracle Net: `<ORACLE_SOURCE_HOST>:1521/<SERVICE_NAME>`
- GoldenGate Extract đọc redo logs từ source — không ảnh hưởng hiệu năng giao dịch

### 3.3 PC chuẩn bị (FEDORA 41+ — có internet)
- Dùng để pull Docker images, tải Oracle installer, đóng gói artifact
- Workflow Docker: `docker pull` → `docker save | gzip` → `scp` → `docker load`
- Workflow Oracle: tải installer từ oracle.com → SCP sang server → cài đặt trên OS
- **Không bao giờ** tải trực tiếp trên server

### 3.4 Mô hình triển khai

**Development (1 server):**
```
Server (24 GB RAM, Oracle Linux 8.10):
├── Oracle Database 19c (Source instance + Destination instance)
├── Oracle GoldenGate 21c (Extract + Replicat)
├── Docker:
│   ├── Kafka (1 broker)
│   ├── Schema Registry
│   ├── MinIO
│   └── Superset
└── Oracle Enterprise Manager (tùy chọn — dùng OGG GGSCI thay thế)
```

**Production (4-7 server):**
```
Server 1: Oracle Source DB + GoldenGate Extract + Data Pump
Server 2: Kafka Broker 1 + Schema Registry + ZooKeeper/KRaft
Server 3: Kafka Broker 2 + Broker 3 (tùy chọn)
Server 4: Oracle Destination Primary + GoldenGate Replicat + OEM + Superset
Server 5: Oracle Destination Standby (Data Guard) + Superset (read-only)
Server 6: MinIO (sao lưu)
Server 7: DR Site (tùy chọn)
```

---

## 4. Kiến trúc tổng quan

### 4.1 Kiến trúc 3 Tier

```
┌────────────────────────────────────────────────────────────────────────────┐
│                           PRESENTATION TIER                                │
│                                                                            │
│  BI Tool (Superset / Metabase)                                             │
│  ├── Dashboards: real-time KPIs, trend analysis                            │
│  ├── Reports: periodic statistical reports (PDF/Excel export)              │
│  ├── Authentication: SSO + MFA via LDAP/AD                                 │
│  └── Connection: Oracle JDBC → Oracle Destination (RPT_STAT schema)        │
│                                                                            │
│  Oracle Enterprise Manager (OEM)                                           │
│  └── Monitoring: DB health, GoldenGate status, Data Guard lag              │
└────────────────────────────────────────────────────────────────────────────┘
                                     ▲
┌────────────────────────────────────────────────────────────────────────────┐
│                        SERVING / COMPUTE TIER                              │
│                                                                            │
│  Oracle Database — Reporting (Destination)                                  │
│  ├── RPT_RAW schema: mirror tables (replicated 1:1 từ source)              │
│  ├── RPT_STAT schema: Materialized Views + aggregation tables              │
│  ├── RPT_META schema: metric definitions, period management, audit log     │
│  ├── RPT_SECURITY schema: OLS policy, VPD policies, user-court mapping     │
│  ├── Oracle Label Security: row-level classification labels                │
│  ├── Oracle VPD: row-level access by court/region/role                     │
│  ├── Oracle TDE: AES-256 tablespace encryption                            │
│  ├── Oracle Scheduler: MView refresh, data quality checks, archive jobs    │
│  ├── PL/SQL: PKG_PERIOD_MGMT, PKG_DATA_QUALITY, PKG_METRIC_CALC           │
│  └── Oracle Data Guard: Active Standby (HA/DR)                             │
│                                                                            │
│  MinIO (S3-compatible Object Storage)                                      │
│  └── Backup/Archive: RMAN backups, GoldenGate trail files                  │
└────────────────────────────────────────────────────────────────────────────┘
                                     ▲
┌────────────────────────────────────────────────────────────────────────────┐
│                          TRANSPORT TIER                                     │
│                                                                            │
│  Apache Kafka Cluster                                                      │
│  ├── Broker(s): durable message buffer, 7-day retention                    │
│  ├── Schema Registry: Avro schema management for CDC events                │
│  ├── Topics: 1 topic per source table (partitioned by PK)                  │
│  └── Security: SSL/TLS + SASL authentication                              │
└────────────────────────────────────────────────────────────────────────────┘
                                     ▲
┌────────────────────────────────────────────────────────────────────────────┐
│                           SOURCE TIER                                      │
│                                                                            │
│  Oracle Database — Operational (Source)                                     │
│  ├── Case management data (100+ tòa án)                                    │
│  ├── Oracle GoldenGate Extract: capture CDC từ redo logs                   │
│  ├── Oracle GoldenGate Data Pump: forward to Kafka                         │
│  └── Trail files: local 48h, archive to MinIO 90 ngày                      │
└────────────────────────────────────────────────────────────────────────────┘
```

### 4.2 Luồng dữ liệu tổng quan

```
Oracle Source → GoldenGate Extract → GoldenGate Pump → Kafka → GoldenGate Replicat → Oracle Destination
                                                                                         │
                                                                              ┌──────────┤
                                                                              ▼          ▼
                                                                        MViews/PL/SQL  BI Tool
                                                                        (auto refresh) (query)
```

**Latency mục tiêu:** Source commit → Destination visible < 30 giây (thường < 10 giây)

---

## 5. Technology Stack

| # | Thành phần | Công nghệ | Version | License | Vai trò | Cài đặt |
|---|---|---|---|---|---|---|
| 1 | DB nguồn | Oracle Database | 19c/21c | Oracle | Dữ liệu nghiệp vụ tòa án | Trực tiếp trên OS |
| 2 | Đồng bộ | Oracle GoldenGate | 21c | Oracle | CDC real-time extraction & apply | Trực tiếp trên OS |
| 3 | Buffer | Apache Kafka | 3.9.x | Apache 2.0 | Durable message buffer | Docker container |
| 4 | Schema mgmt | Confluent Schema Registry | 7.6.x | Confluent CCL | Avro schema management | Docker container |
| 5 | DB báo cáo | Oracle Database | 19c/21c | Oracle | Reporting, MViews, security | Trực tiếp trên OS |
| 6 | Sao lưu | MinIO | Latest | AGPL-3.0 | Backup/archive (S3-compatible) | Docker container |
| 7 | BI tool | Apache Superset | 3.x | Apache 2.0 | Dashboard & báo cáo | Docker container |
| 8 | Giám sát | Oracle Enterprise Manager | 13c | Oracle | DB, Data Guard, OGG monitoring | Trực tiếp trên OS |
| 9 | Giám sát Kafka | Prometheus + Grafana | Latest | Apache 2.0 | Kafka JMX metrics | Docker container |
| 10 | Container | Docker + Docker Compose | Latest | Apache 2.0 | Kafka, MinIO, BI deployment | Trực tiếp trên OS |

**Tại sao Oracle không chạy trong Docker?**
- Hiệu suất tốt hơn (truy cập trực tiếp shared memory, disk I/O)
- Oracle không hỗ trợ đầy đủ Docker cho môi trường sản xuất
- Oracle Enterprise Manager cần truy cập trực tiếp OS
- Oracle Data Guard yêu cầu cấu hình OS-level (network, filesystem)

---

## 6. Cấu trúc thư mục

```
/opt/reporting/
├── .env.dev                        # Biến cấu hình dev — nguồn sự thật duy nhất
├── .env.prod                       # Biến cấu hình prod (dùng sau)
├── .env -> .env.dev                # symlink mặc định
│
├── docker-compose.kafka.yml        # Kafka broker + ZooKeeper
├── docker-compose.schema-registry.yml  # Schema Registry
├── docker-compose.minio.yml        # MinIO (backup storage)
├── docker-compose.superset.yml     # Superset BI
├── docker-compose.monitoring.yml   # Prometheus + Grafana (Kafka monitoring)
│
├── goldengate/
│   ├── extract/
│   │   └── ext_rpt.prm             # Extract process parameter file
│   ├── pump/
│   │   └── pump_rpt.prm            # Data Pump process parameter file
│   ├── replicat/
│   │   └── rep_rpt.prm             # Replicat process parameter file
│   └── kafka-handler/
│       └── kafka-handler.properties # Kafka Handler configuration
│
├── oracle/
│   ├── scripts/
│   │   ├── 01_create_schemas.sql       # RPT_RAW, RPT_STAT, RPT_META, RPT_SECURITY
│   │   ├── 02_create_raw_tables.sql    # Mirror tables in RPT_RAW
│   │   ├── 03_create_mview_logs.sql    # MView logs for Fast Refresh
│   │   ├── 04_create_mviews.sql        # Materialized Views in RPT_STAT
│   │   ├── 05_create_packages.sql      # PKG_PERIOD_MGMT, PKG_DATA_QUALITY, PKG_METRIC_CALC
│   │   ├── 06_create_scheduler_jobs.sql # Oracle Scheduler jobs
│   │   ├── 07_setup_ols.sql            # Oracle Label Security policy
│   │   ├── 08_setup_vpd.sql            # VPD policy functions
│   │   ├── 09_setup_tde.sql            # TDE tablespace encryption
│   │   ├── 10_setup_audit.sql          # Unified Audit policies
│   │   └── 11_setup_dataguard.sql      # Data Guard configuration
│   ├── backup/
│   │   ├── rman_full.sh            # RMAN full backup script
│   │   ├── rman_incr.sh            # RMAN incremental backup script
│   │   └── archive_trails.sh       # GoldenGate trail archive script
│   └── tnsnames.ora                # TNS configuration
│
├── kafka/
│   └── server.properties           # Kafka broker overrides (nếu cần)
│
├── superset/
│   └── superset_config.py          # Superset configuration
│
├── drivers/
│   └── ojdbc11.jar                 # Oracle JDBC driver — tải thủ công
│
├── images/                         # Docker image archives (.tar.gz) từ PC
│
└── data/                           # Docker named volumes mount point
    ├── kafka/
    ├── minio/
    └── zookeeper/
```

---

## 7. Pipeline CDC chi tiết

### 7.1 GoldenGate Extract (Source side)

| Cấu hình | Giá trị |
|---|---|
| Mode | Integrated Extract (Oracle 12c+) |
| Source | Oracle redo/archive logs |
| Operations | INSERT, UPDATE, DELETE |
| Filtering | Chỉ capture tables cần thiết (TABLEEXCLUDE cho tables không cần) |
| Trail files | Local trail, 48 giờ retention |
| Checkpoint | Mỗi 10 giây |
| Encryption | AES-256 cho trail files |

**Extract process config mẫu:**
```
EXTRACT ext_rpt
USERIDALIAS ogg_source DOMAIN OracleGoldenGate
EXTTRAIL /u01/ogg/dirdat/et
LOGALLSUPCOLS
UPDATERECORDFORMAT COMPACT
TABLE source_owner.case_*;
TABLE source_owner.court_*;
TABLE source_owner.judge_*;
TABLE source_owner.stat_*;
```

### 7.2 GoldenGate Data Pump (Source side → Kafka)

| Cấu hình | Giá trị |
|---|---|
| Handler | Kafka Handler (Big Data Adapter) |
| Format | Avro (schema tự động đăng ký vào Schema Registry) |
| Topic naming | `ogg.<schema>.<table>` (1 topic per table) |
| Partitioning | Theo primary key — đảm bảo ordering per-row |
| Delivery | At-least-once |

**Data Pump config mẫu:**
```
EXTRACT pump_rpt
RMTHOST kafka-broker, MGRPORT 7809
RMTTRAIL /u01/ogg/dirdat/rt
TABLE source_owner.*;

-- Kafka Handler properties
gg.handler.kafka.type=kafka
gg.handler.kafka.topicMappingTemplate=ogg.${schemaName}.${tableName}
gg.handler.kafka.keyMappingTemplate=${primaryKeys}
gg.handler.kafka.format=avro_op
gg.handler.kafka.SchemaTopicName=ogg.schema
gg.handler.kafka.BlockingSend=true
gg.handler.kafka.mode=op
```

### 7.3 Kafka Cluster (Transport)

| Cấu hình | Dev | Production |
|---|---|---|
| Brokers | 1 | 3 |
| Replication Factor | 1 | 3 |
| Retention | 7 ngày (168 giờ) | 7 ngày (168 giờ) |
| Compression | lz4 | lz4 |
| Partition count | 3 per topic | Theo throughput |
| Min ISR | 1 | 2 |
| Security | SASL_SSL (SCRAM-SHA-512) | SASL_SSL (SCRAM-SHA-512) |

**Topic naming convention:**
```
ogg.<schema_name>.<table_name>

Ví dụ:
  ogg.source_owner.case_criminal_01    -- bảng vụ án hình sự
  ogg.source_owner.case_civil_01       -- bảng vụ án dân sự
  ogg.source_owner.court_info          -- bảng thông tin tòa án
  ogg.source_owner.stat_monthly        -- bảng thống kê tháng
```

**Dead Letter Topic:** `ogg.dead_letter` — chứa các bản ghi lỗi không thể xử lý.

### 7.4 GoldenGate Replicat (Kafka → Oracle Destination)

| Cấu hình | Giá trị |
|---|---|
| Mode | Coordinated Replicat (parallel apply) |
| Source | Kafka topics |
| Target | Oracle Destination DB — RPT_RAW schema |
| Thread count | 4 (adjustable) |
| Batch size | 1000 operations |
| Error handling | HANDLECOLLISIONS, REPERROR (DISCARD, retry 3x) |
| Dead letter | Kafka topic `ogg.dead_letter` cho records lỗi |

**Replicat config mẫu:**
```
REPLICAT rep_rpt
USERIDALIAS ogg_target DOMAIN OracleGoldenGate
MAP source_owner.*, TARGET rpt_raw.*;
HANDLECOLLISIONS
BATCHSQL BATCHTRANSOPS 1000
GROUPTRANSOPS 1000
REPERROR (DEFAULT, EXCEPTION)
```

### 7.5 End-to-End Latency Breakdown

| Bước | Latency thường | Latency tối đa |
|---|---|---|
| Extract (redo → trail) | < 1 giây | < 3 giây |
| Pump (trail → Kafka) | < 2 giây | < 5 giây |
| Kafka (buffer) | < 1 giây | < 2 giây |
| Replicat (Kafka → Oracle) | < 5 giây | < 15 giây |
| **Tổng** | **< 10 giây** | **< 25 giây** |

---

## 8. Oracle Destination — Serving Layer

### 8.1 Schema Organization

```
Oracle Destination DB
├── RPT_RAW (schema)
│   ├── Bảng mirror 1:1 từ source (GoldenGate apply vào đây)
│   ├── Triggers: audit trail cho mỗi thay đổi
│   ├── Indexes: matching source indexes + thêm cho reporting
│   └── Materialized View Logs (cho Fast Refresh)
│
├── RPT_STAT (schema)
│   ├── Materialized Views (aggregation, KPI calculation)
│   ├── SNAPSHOT_YYYYMM_* tables (period-locked, READ-ONLY)
│   └── Summary tables (pre-computed cho dashboard)
│
├── RPT_META (schema)
│   ├── METRIC_DEFINITIONS: tên, công thức, version, approval status
│   ├── PERIOD_MGMT: kỳ báo cáo, trạng thái (OPEN/CLOSED/LOCKED)
│   ├── DATA_QUALITY_LOG: kết quả kiểm tra chất lượng
│   └── AUDIT_TRAIL: lịch sử thay đổi metric, period, access
│
└── RPT_SECURITY (schema)
    ├── OLS policy configuration
    ├── VPD policy functions
    └── USER_COURT_ACCESS: bảng ánh xạ người dùng - tòa án
```

### 8.2 Materialized Views Strategy

| Loại MView | Refresh Mode | Tần suất | Ví dụ |
|---|---|---|---|
| **Fast Refresh** | ON DEMAND | Mỗi 5 phút | mv_cases_by_court_month, mv_clearance_rate |
| **Fast Refresh** | ON COMMIT | Real-time | mv_current_pending (tổng vụ đang xử lý) |
| **Complete Refresh** | SCHEDULED | Mỗi 1 giờ | mv_workload_index (KPI phức tạp) |
| **Complete Refresh** | SCHEDULED | Daily (2:00 AM) | mv_national_summary (tổng hợp toàn quốc) |

> Fast Refresh yêu cầu Materialized View Logs trên bảng RPT_RAW.

### 8.3 PL/SQL Packages

```
PKG_PERIOD_MGMT — Quản lý kỳ báo cáo
├── open_period(p_year, p_month)    — mở kỳ báo cáo mới
├── close_period(p_year, p_month)   — đóng kỳ, tạo snapshot
├── lock_period(p_year, p_month)    — khoá, chuyển sang READ-ONLY tablespace
└── restate_period(p_year, p_month) — tái lập (yêu cầu approval)

PKG_DATA_QUALITY — Kiểm tra chất lượng dữ liệu
├── check_completeness(p_table)     — kiểm tra NULL, missing records
├── check_reconciliation(p_table)   — đối chiếu source vs destination counts
├── check_duplicates(p_table)       — phát hiện bản ghi trùng
└── check_outliers(p_table)         — phát hiện giá trị bất thường

PKG_METRIC_CALC — Tính toán chỉ tiêu thống kê
├── calc_case_duration_avg(...)     — thời gian xử lý vụ án trung bình
├── calc_clearance_rate(...)        — tỷ lệ giải quyết án
├── calc_workload_index(...)        — chỉ số khối lượng công việc
└── refresh_all_metrics(p_period)   — refresh tất cả metrics cho 1 kỳ
```

### 8.4 Oracle Scheduler Jobs

| Job | Schedule | Mô tả |
|---|---|---|
| `JOB_MVIEW_FAST_5MIN` | Mỗi 5 phút | Refresh Fast MViews |
| `JOB_MVIEW_COMPLETE_1H` | Mỗi 1 giờ | Refresh Complete MViews (hourly) |
| `JOB_MVIEW_DAILY` | 02:00 AM daily | Refresh Complete MViews (daily) |
| `JOB_DATA_QUALITY` | 03:00 AM daily | Chạy PKG_DATA_QUALITY checks |
| `JOB_TRAIL_ARCHIVE` | Mỗi 6 giờ | Archive GoldenGate trail files → MinIO |
| `JOB_RMAN_INCR` | 01:00 AM daily | RMAN incremental backup → MinIO |
| `JOB_RMAN_FULL` | Sunday 00:00 | RMAN full backup → MinIO |

---

## 9. Bảo mật

### 9.1 Oracle Label Security (OLS)

Phân loại dữ liệu theo mức bảo mật tại row level.

| Level | Label | Numeric | Mô tả |
|---|---|---|---|
| Mật | `C` | 100 | Dữ liệu nội bộ ngành |
| Tối Mật | `S` | 200 | Dữ liệu vụ án nhạy cảm |
| Tuyệt Mật | `TS` | 300 | Dữ liệu an ninh quốc gia |

- Policy `RPT_OLS_POLICY` áp dụng trên tất cả bảng RPT_RAW và RPT_STAT
- Column `OLS_LABEL` (hidden) trên mỗi bảng
- GoldenGate Replicat gắn label tự động:
  - `source_schema.case_criminal_*` → `TS`
  - `source_schema.case_civil_*` → `S`
  - `source_schema.stat_*` → `C`
- User chỉ query được rows có label ≤ mức clearance của user

### 9.2 Oracle VPD (Virtual Private Database)

Tự động filter dữ liệu theo đơn vị/tòa/khu vực của user.

```sql
-- VPD Policy Function
FUNCTION vpd_court_filter(
    p_schema IN VARCHAR2,
    p_table  IN VARCHAR2
) RETURN VARCHAR2 IS
BEGIN
    RETURN 'court_id IN (
        SELECT court_id FROM rpt_security.user_court_access
        WHERE username = SYS_CONTEXT(''USERENV'', ''SESSION_USER'')
    )';
END;
```

- Tự động thêm WHERE clause vào mọi query
- Kết hợp với OLS: VPD filter trước (đơn vị), OLS filter sau (mức mật)
- Không thể bypass — enforced tại database engine level

### 9.3 Mã hóa

| Lớp | Công nghệ | Thuật toán |
|---|---|---|
| At-rest (Oracle DB) | Oracle TDE | AES-256, tablespace encryption |
| At-rest (MinIO) | MinIO SSE-S3 | AES-256 |
| At-rest (Kafka) | Disk encryption (OS level) | LUKS + AES-256 |
| In-transit (DB connections) | Oracle Native Encryption / TLS 1.2+ | — |
| In-transit (Kafka) | TLS 1.2+ | — |
| In-transit (GoldenGate) | AES-256 trail encryption | — |
| In-transit (BI → Oracle) | JDBC over TLS 1.2+ | — |
| Key management | Oracle Wallet / Oracle Key Vault | — |

### 9.4 Identity & Access Management

```
┌─────────────────────────────────────────────────────┐
│     LDAP / Active Directory (Identity Provider)      │
│     ├── User accounts & groups                       │
│     └── MFA enforcement                              │
└────────────────────┬────────────────────────────────┘
                     │ SSO + MFA
          ┌──────────┼──────────────┐
          ▼          ▼              ▼
       BI Tool    Oracle DB     Oracle EM
      (Superset)  (Enterprise   (Enterprise
                   User Security) Manager)
```

| Tính năng | Triển khai |
|---|---|
| Authentication | SSO (SAML/OIDC) + MFA |
| Authorization | RBAC via Oracle roles, mapped from AD groups |
| Row-level | OLS + VPD (xem 9.1, 9.2) |
| Privileged Access | Oracle Database Vault — tách DBA khỏi data access |
| Session management | Idle timeout 30 phút, concurrent session limit |
| Password policy | Oracle Profile — complexity, expiry, lockout |

### 9.5 Audit & Logging

| Nguồn | Công nghệ | Retention |
|---|---|---|
| Oracle DB | Unified Audit | 365 ngày (online 90, archive 275) |
| GoldenGate | OGG Report files | 90 ngày |
| Kafka | Broker logs | 30 ngày |
| OS / Server | Syslog / journald | 365 ngày |
| BI Tool | Application logs | 90 ngày |

- Oracle Unified Audit: ghi lại SELECT/DML/DDL/login/privilege changes
- Audit logs: immutable (AUDIT_TRAIL = DB, EXTENDED)
- SIEM integration: Oracle Audit Vault hoặc syslog forward

### 9.6 Network Security

```
┌─────────────────────────────────────────────────────────────────┐
│                        NETWORK ZONES                            │
│                                                                 │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐          │
│  │ SOURCE ZONE  │  │ PROCESS ZONE │  │ REPORT ZONE  │          │
│  │              │  │              │  │              │          │
│  │ Oracle Src   │──▶ Kafka        │──▶ Oracle Dest  │          │
│  │ GoldenGate   │  │ Schema Reg   │  │ BI Tool      │          │
│  │              │  │ GoldenGate   │  │ Oracle EM    │          │
│  │              │  │ Replicat     │  │              │          │
│  └──────────────┘  └──────────────┘  └──────────────┘          │
│                                                                 │
│  Firewall rules: chỉ cho phép port cần thiết giữa các zone     │
│  Bastion host: quản trị qua jump server, không truy cập trực tiếp│
└─────────────────────────────────────────────────────────────────┘
```

**Firewall Rules:**

| Source Zone | Dest Zone | Port | Protocol | Mô tả |
|---|---|---|---|---|
| SOURCE | PROCESS | 9092 | TCP/TLS | GoldenGate → Kafka |
| SOURCE | PROCESS | 8081 | TCP/TLS | GoldenGate → Schema Registry |
| PROCESS | REPORT | 1521 | TCP/TLS | GoldenGate Replicat → Oracle Dest |
| REPORT | REPORT | 8088/3000 | TCP/TLS | User → BI Tool |
| REPORT | REPORT | 7803 | TCP/TLS | OEM → Oracle Dest |
| ADMIN | ALL | 22 | TCP | Bastion → SSH (quản trị) |

---

## 10. HA, DR & Backup

### 10.1 High Availability

| Thành phần | HA Strategy | Failover |
|---|---|---|
| Oracle Destination | Data Guard Active Standby | Fast-Start Failover (auto, < 30s) |
| Kafka | Multi-broker cluster (3 brokers, prod) | Partition reassignment (auto) |
| GoldenGate Extract | Checkpoint-based recovery | Auto restart by Manager |
| GoldenGate Replicat | Checkpoint-based recovery | Auto restart by Manager |
| BI Tool | Multiple instances + load balancer | Health check + redirect |

### 10.2 Oracle Data Guard Configuration

```
                 ┌─────────────────┐
                 │   Data Guard     │
                 │   Broker         │
                 └────────┬────────┘
                          │
          ┌───────────────┼───────────────┐
          ▼               │               ▼
┌─────────────────┐       │     ┌─────────────────┐
│    PRIMARY      │       │     │    STANDBY       │
│  Oracle Dest    │───────┘     │  Oracle Dest     │
│    (Active)     │    redo     │  (Read-Only      │
│                 │  shipping   │   Active)        │
│  RPT_RAW        │─────────── │  RPT_RAW         │
│  RPT_STAT       │            │  RPT_STAT        │
│  RPT_META       │            │  RPT_META        │
└─────────────────┘            └─────────────────┘
                                        │
                                        ▼
                                  BI Tool (read-only
                                  queries for load
                                  distribution)
```

| Cấu hình | Giá trị |
|---|---|
| Protection Mode | Maximum Availability |
| Redo Transport | SYNC (cùng site) / ASYNC (khác site) |
| Standby Type | Active Data Guard (read-only queries) |
| Fast-Start Failover | Enabled, threshold 30 giây |
| Observer | Trên server thứ 3 |

### 10.3 Disaster Recovery

| Mục tiêu | Target | Thực tế đạt được |
|---|---|---|
| RPO | 6 giờ | < 1 giờ (Data Guard SYNC/Near-SYNC) |
| RTO | 24 giờ | < 2 giờ (Fast-Start Failover + Kafka self-heal) |

**DR Scenarios:**

| Scenario | Detection | Immediate Action | RTO |
|---|---|---|---|
| Oracle Primary down | Data Guard Broker | Fast-Start Failover → Standby | < 30 phút |
| Kafka broker failure | Kafka ISR monitoring | Partition reassignment | < 5 phút |
| GoldenGate Extract crash | OGG Manager | Auto restart from checkpoint | < 2 phút |
| GoldenGate Replicat crash | OGG Manager | Auto restart from checkpoint | < 2 phút |
| Network partition (src ↔ kafka) | GoldenGate lag alert | Buffer in trail files, resume khi network phục hồi | 0 (no data loss) |
| Full site loss | Manual detection | Activate DR site | < 24 giờ |
| Ransomware | Immutable backup detection | Restore từ MinIO WORM backup | < 24 giờ |

### 10.4 Backup Strategy

| Loại Backup | Tần suất | Target | Retention | Encryption |
|---|---|---|---|---|
| RMAN Full | Weekly (Sunday 00:00) | MinIO `rman-full/` | 30 ngày | TDE + SSE-S3 |
| RMAN Incremental | Daily (01:00 AM) | MinIO `rman-incr/` | 30 ngày | TDE + SSE-S3 |
| Archive Logs | Mỗi 30 phút | MinIO `rman-archlog/` | 14 ngày | TDE + SSE-S3 |
| GoldenGate Trails | Mỗi 6 giờ | MinIO `ogg-trails/` | 90 ngày | AES-256 |
| Kafka Config | Daily | MinIO `kafka-config/` | 30 ngày | SSE-S3 |
| Oracle Config (spfile, tnsnames) | On change | MinIO `oracle-config/` | 90 ngày | SSE-S3 |

**WORM Lock:** Tất cả bucket đều bật chế độ WORM (Write Once Read Many). Dữ liệu sau khi ghi vào **không thể bị xóa hoặc ghi đè** trong thời gian retention — chống tấn công ransomware.

**Restore Testing:** Mỗi quý — restore RMAN backup lên test environment, verify data integrity.

---

## 11. Monitoring & Vận hành

### 11.1 Monitoring Architecture

```
┌─────────────────────────────────────────────────────────┐
│                       MONITORING                         │
│                                                          │
│  Oracle Enterprise Manager (OEM) 13c                     │
│  ├── Oracle DB: performance, sessions, tablespace, ASH   │
│  ├── Data Guard: lag, apply rate, protection status       │
│  ├── GoldenGate: Extract/Replicat status, lag, throughput│
│  └── Alerts: email / SNMP                                │
│                                                          │
│  Kafka Monitoring (JMX → Prometheus → Grafana)           │
│  ├── Broker: throughput, disk, partition status           │
│  ├── Consumer lag: GoldenGate Replicat consumer group    │
│  └── Topic: message count, size                          │
│                                                          │
│  MinIO Console                                           │
│  └── Bucket usage, health, replication status            │
└─────────────────────────────────────────────────────────┘
```

### 11.2 Alert Matrix

| Severity | Condition | Action |
|---|---|---|
| **P1 Critical** | GoldenGate Extract ABENDED | Page on-call, check redo logs, restart Extract |
| **P1 Critical** | GoldenGate Replicat ABENDED | Page on-call, check discard file, restart Replicat |
| **P1 Critical** | Oracle Primary DOWN | Data Guard auto-failover, verify Standby promotion |
| **P1 Critical** | Data Guard protection SUSPENDED | Investigate network/storage, resolve within 1h |
| **P2 Warning** | Replication lag > 60 giây | Investigate Replicat performance, check Oracle wait events |
| **P2 Warning** | Tablespace > 85% used | Extend datafile hoặc add datafile |
| **P2 Warning** | Kafka consumer lag > 10,000 | Check Replicat throughput, scale threads |
| **P3 Info** | MView refresh time > SLA | Review MView query plan, consider partitioning |
| **P3 Info** | RMAN backup duration increasing | Check I/O, storage, network to MinIO |

### 11.3 Runbook Structure

Mỗi thành phần có runbook chuẩn:

```
1. TỔNG QUAN — Mục đích, vị trí trong pipeline, dependencies
2. START / STOP — Thứ tự, commands cụ thể, verify health sau start
3. HEALTH CHECK — Commands kiểm tra, metrics theo dõi, ngưỡng bình thường
4. TROUBLESHOOTING — Lỗi thường gặp + cách xử lý, log locations, escalation
5. BACKUP / RESTORE — Quy trình, verify sau restore
6. SCALE — Khi nào cần, cách scale, impact assessment
```

### 11.4 Bàn giao — Checklist kỹ năng

| Kỹ năng | Mức cần thiết | Ghi chú |
|---|---|---|
| Oracle Database Administration | Trung bình-Cao | Core skill, DBA level |
| Oracle GoldenGate | Trung bình | Extract/Replicat management |
| Apache Kafka | Cơ bản | Broker management, topic monitoring |
| PL/SQL | Trung bình | Maintain MViews, packages |
| Linux Administration | Cơ bản | Server, cron, disk management |
| BI Tool (Superset/Metabase) | Cơ bản | Dashboard creation, user management |

---

## 12. Cấu hình Centralized — `.env`

> **QUAN TRỌNG:** Docker Compose `.env` file KHÔNG hỗ trợ `${VAR}` interpolation.
> Mọi giá trị phải là absolute — không reference biến khác trong cùng file.

```env
# ============================================================
# GLOBAL
# ============================================================
COMPOSE_PROJECT_NAME=reporting
ENVIRONMENT=dev
DATA_ROOT=/opt/reporting/data
CONFIG_ROOT=/opt/reporting

# ============================================================
# NETWORK
# ============================================================
SERVER_IP=192.168.1.100              # << SỬA thành IP thực của server
INTERNAL_NETWORK=reporting-net

# ============================================================
# ORACLE SOURCE
# ============================================================
ORACLE_SOURCE_HOST=192.168.1.50      # << SỬA thành IP Oracle source DB
ORACLE_SOURCE_PORT=1521
ORACLE_SOURCE_SERVICE=ORCL
ORACLE_SOURCE_OGG_USER=ogg_source    # GoldenGate Extract user
ORACLE_SOURCE_OGG_PASSWORD=changeme  # << SỬA

# ============================================================
# ORACLE DESTINATION
# ============================================================
ORACLE_DEST_HOST=192.168.1.100       # << SỬA (cùng server cho dev)
ORACLE_DEST_PORT=1522                # Port khác source nếu cùng server
ORACLE_DEST_SERVICE=RPDB
ORACLE_DEST_OGG_USER=ogg_target      # GoldenGate Replicat user
ORACLE_DEST_OGG_PASSWORD=changeme    # << SỬA
ORACLE_DEST_RPT_RAW_USER=rpt_raw
ORACLE_DEST_RPT_STAT_USER=rpt_stat
ORACLE_DEST_RPT_META_USER=rpt_meta
ORACLE_DEST_RPT_SECURITY_USER=rpt_security

# ============================================================
# ORACLE GOLDENGATE
# ============================================================
OGG_HOME=/u01/ogg
OGG_TRAIL_DIR=/u01/ogg/dirdat
OGG_MGR_PORT=7809

# ============================================================
# KAFKA
# ============================================================
KAFKA_BROKER_PORT=9092
KAFKA_BROKER_INTERNAL_PORT=29092
KAFKA_LOG_RETENTION_HOURS=168
KAFKA_LOG_SEGMENT_BYTES=536870912
KAFKA_DATA_DIR=/opt/reporting/data/kafka
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=SCRAM-SHA-512
ZOOKEEPER_PORT=2181

# ============================================================
# SCHEMA REGISTRY
# ============================================================
SCHEMA_REGISTRY_PORT=8081

# ============================================================
# MINIO (BACKUP STORAGE)
# ============================================================
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=minioadmin123     # << SỬA cho production
MINIO_API_PORT=9000
MINIO_CONSOLE_PORT=9001
MINIO_DATA_DIR=/opt/reporting/data/minio
# Buckets cho backup
MINIO_BUCKET_RMAN_FULL=rman-full
MINIO_BUCKET_RMAN_INCR=rman-incr
MINIO_BUCKET_RMAN_ARCHLOG=rman-archlog
MINIO_BUCKET_OGG_TRAILS=ogg-trails
MINIO_BUCKET_KAFKA_CONFIG=kafka-config
MINIO_BUCKET_ORACLE_CONFIG=oracle-config

# ============================================================
# SUPERSET (BI TOOL)
# ============================================================
SUPERSET_PORT=8088
SUPERSET_SECRET_KEY=superset-dev-secret-key-change-in-prod
SUPERSET_ADMIN_USER=admin
SUPERSET_ADMIN_PASSWORD=admin123      # << SỬA cho production
SUPERSET_ADMIN_EMAIL=admin@reporting.local
# Connection string to Oracle Destination
SUPERSET_ORACLE_URI=oracle+cx_oracle://rpt_stat:password@ORACLE_DEST_HOST:ORACLE_DEST_PORT/RPDB

# ============================================================
# MONITORING
# ============================================================
OEM_PORT=7802
OEM_AGENT_PORT=7803
PROMETHEUS_PORT=9090
GRAFANA_PORT=3000

# ============================================================
# DRIVERS
# ============================================================
OJDBC_JAR_PATH=/opt/reporting/drivers/ojdbc11.jar
```

> **Checklist trước khi deploy:**
> 1. Thay `SERVER_IP` thành IP thực
> 2. Thay `ORACLE_SOURCE_*` và `ORACLE_DEST_*` thành thông tin thực
> 3. Đổi tất cả default passwords
> 4. `.env.dev` không được commit lên git

---

## 13. Networking & Port Matrix

### 13.1 Service Ports

```
Docker network: reporting-net (bridge)

Service              Container/Process     Internal Port    Host Port
──────────────────────────────────────────────────────────────────────
Kafka                kafka                 9092             9092
Schema Registry      schema-registry       8081             8081
MinIO API            minio                 9000             9000
MinIO Console        minio                 9001             9001
Superset             superset              8088             8088
Prometheus           prometheus            9090             9090
Grafana              grafana               3000             3000
Oracle Source        (OS process)          1521             1521
Oracle Destination   (OS process)          1522             1522
GoldenGate Manager   (OS process)          7809             7809
OEM Console          (OS process)          7802             7802
OEM Agent            (OS process)          7803             7803
```

### 13.2 Full Connection Matrix

| Source | Destination | Port | Protocol | Mã hóa | Mục đích |
|---|---|---|---|---|---|
| GoldenGate Extract | Oracle Source | 1521 | SQL*Net | TLS 1.2+ | Đọc redo logs |
| GoldenGate Pump | Kafka Broker | 9092 | Kafka Producer | SASL_SSL | Gửi CDC events |
| GoldenGate Pump | Schema Registry | 8081 | HTTPS | TLS 1.2+ | Đăng ký/tra cứu schema |
| Kafka Broker | GoldenGate Replicat | 9092 | Kafka Consumer | SASL_SSL | Đọc CDC events |
| GoldenGate Replicat | Oracle Destination | 1522 | SQL*Net | TLS 1.2+ | Apply DML |
| Oracle Primary | Oracle Standby | 1521 | Oracle Net | TLS 1.2+ | Redo shipping (Data Guard) |
| Superset | Oracle Destination | 1522 | JDBC | TLS 1.2+ | Truy vấn báo cáo |
| Superset | Oracle Standby | 1521 | JDBC | TLS 1.2+ | Truy vấn chỉ đọc |
| RMAN | MinIO | 9000 | S3 API | HTTPS | Sao lưu dữ liệu |
| OGG Trail Archive | MinIO | 9000 | S3 API | HTTPS | Archive trail files |
| Người dùng | Superset | 8088 | HTTPS | TLS 1.2+ | Truy cập web |
| OEM Agent | OEM Server | 7803 | HTTPS | TLS 1.2+ | Giám sát |
| Admin | Bastion Host | 22 | SSH | TLS | Quản trị từ xa |

---

## 14. Các luồng dữ liệu

Hệ thống có **8 luồng dữ liệu** chính:

### Luồng 1: Đồng bộ dữ liệu CDC (Real-time)
```
Cán bộ tòa → Ứng dụng → Oracle Source → Redo Logs → GG Extract → Trail → GG Pump
→ Schema Registry → Kafka → GG Replicat → Oracle Destination (RPT_RAW)
```
- **Latency:** < 10 giây (thường) / < 25 giây (tối đa)
- **Xử lý lỗi:** Checkpoint recovery, dead letter topic, HANDLECOLLISIONS

### Luồng 2: Tính toán thống kê (MViews & PL/SQL)
```
RPT_RAW (dữ liệu gốc) → Oracle Scheduler triggers → MView Refresh
→ RPT_STAT (kết quả thống kê)
```
- **Fast Refresh:** mỗi 5 phút (chỉ tính lại dữ liệu thay đổi)
- **ON COMMIT:** real-time (chỉ số "đang xử lý")
- **Complete Refresh:** mỗi 1 giờ / hàng ngày (KPI phức tạp)

### Luồng 3: Truy vấn báo cáo (BI Query)
```
Người dùng → Trình duyệt → SSO Gateway → Superset → Oracle Destination
→ VPD filter (đơn vị) → OLS filter (cấp mật) → Kết quả đã lọc → Dashboard
```
- **Quan trọng:** Superset gửi SQL bình thường — Oracle tự động lọc dữ liệu

### Luồng 4: Quản lý kỳ báo cáo
```
OPEN → [dữ liệu cập nhật liên tục]
     → CLOSED → [tạo SNAPSHOT_YYYYMM_*, dữ liệu khóa]
     → LOCKED → [tablespace READ-ONLY, không ai sửa được]
```
- **Tái lập (restate):** Chỉ từ CLOSED → OPEN, yêu cầu phê duyệt cấp cao

### Luồng 5: Sao lưu & Khôi phục
```
Oracle RMAN → MinIO (WORM) | GoldenGate Trail Archive → MinIO (WORM)
```
- **Khôi phục nhanh:** Oracle Flashback (xóa nhầm, < 5 phút)
- **Khôi phục toàn bộ:** RMAN full restore (< 4 giờ)
- **Chống ransomware:** MinIO WORM backup (< 24 giờ)

### Luồng 6: Giám sát & Cảnh báo
```
Oracle DB / GoldenGate / Data Guard → OEM → Cảnh báo (P1/P2/P3)
Kafka → JMX → Prometheus → Grafana → Cảnh báo
```

### Luồng 7: Xác thực & Phân quyền
```
Người dùng → SSO (LDAP/AD + MFA) → Superset → Oracle Destination
→ RBAC (roles) → VPD (đơn vị) → OLS (cấp mật) → Database Vault (tách DBA)
```
- **7 lớp bảo mật** áp dụng tuần tự

### Luồng 8: Dự phòng HA/DR
```
Oracle Primary → Redo Shipping → Oracle Standby
Data Guard Observer giám sát liên tục
Nếu Primary down > 30 giây → Fast-Start Failover → Standby lên Primary
```

---

## 15. Ràng buộc & Quy tắc bắt buộc

### Môi trường
- **TUYỆT ĐỐI KHÔNG** `docker pull`, `wget`, `curl` từ internet trên server
- Mọi binary, installer, image đều được chuẩn bị trên PC Fedora và transfer qua SCP
- Oracle JDBC `ojdbc11.jar` mount vào container Superset, không build vào image
- Hệ thống hoạt động trong mạng nội bộ (LAN), không kết nối Internet

### Cài đặt
- Oracle Database & GoldenGate: cài **trực tiếp trên OS** (Oracle Linux) — KHÔNG dùng Docker
- Kafka, Schema Registry, MinIO, Superset: **Docker containers**
- Oracle Enterprise Manager: cài trực tiếp trên OS

### Cấu hình
- **Một nguồn sự thật duy nhất:** `.env` — không hardcode giá trị trong yml hoặc scripts
- `.env` file KHÔNG hỗ trợ `${VAR}` interpolation — mọi giá trị phải là absolute
- Tất cả Docker services thuộc cùng network `reporting-net`

### Docker Compose
- Tách file yml theo component — không gộp tất cả vào 1 file
- Named volumes cho tất cả data persistence
- Healthcheck bắt buộc cho: kafka, zookeeper, minio, schema-registry
- Log rotation: `{"max-size": "100m", "max-file": "3"}`
- `depends_on` với `condition: service_healthy` cho service dependencies

### Oracle
- Oracle Database Enterprise Edition là bắt buộc (cho OLS, VPD, TDE, Data Guard)
- Oracle GoldenGate cần giấy phép riêng (hoặc bao gồm trong hợp đồng Oracle)
- Dữ liệu không biến đổi trong pipeline — sao chép nguyên bản từ source sang RPT_RAW
- Mọi tính toán thống kê chỉ thực hiện trên Oracle Destination (MViews, PL/SQL)

### Bảo mật
- `.env` không được commit lên git
- Đổi tất cả default passwords trước khi expose ra LAN
- TLS bắt buộc cho mọi kết nối giữa các thành phần (production)
- Audit logging phải bật từ ngày đầu (Oracle Unified Audit)
- Số lượng bảng đồng bộ: tối đa 200 bảng

---

## 16. Phased Implementation Order

### Phase 1 — Oracle Destination Database Setup
**Mục tiêu:** Oracle Destination instance chạy, 4 schemas tạo sẵn

**Thao tác:**
- Cài đặt Oracle Database 19c trên server (hoặc tạo instance mới nếu đã có)
- Tạo 4 schemas: RPT_RAW, RPT_STAT, RPT_META, RPT_SECURITY
- Tạo tablespaces riêng cho mỗi schema
- Chạy `oracle/scripts/01_create_schemas.sql`

**Verify checklist:**
- [ ] Oracle instance RPDB chạy: `sqlplus / as sysdba` → `SELECT STATUS FROM V$INSTANCE` → OPEN
- [ ] 4 schemas tồn tại: `SELECT USERNAME FROM DBA_USERS WHERE USERNAME LIKE 'RPT_%'`
- [ ] Tablespaces tạo đúng: `SELECT TABLESPACE_NAME FROM DBA_TABLESPACES`
- [ ] Kết nối từ xa: `tnsping RPDB` → OK

---

### Phase 2 — Oracle GoldenGate Installation
**Mục tiêu:** GoldenGate cài đặt, Manager process chạy

**Thao tác:**
- Cài đặt Oracle GoldenGate 21c trên server
- Cấu hình Manager process
- Tạo GoldenGate users trên Source và Destination
- Cấu hình credential store

**Verify checklist:**
- [ ] GoldenGate home: `$OGG_HOME/ggsci` chạy được
- [ ] Manager running: `GGSCI> INFO MGR` → RUNNING
- [ ] Credential store: `GGSCI> INFO CREDENTIALSTORE` → có ogg_source, ogg_target

---

### Phase 3 — Kafka + Schema Registry (Docker)
**Mục tiêu:** Kafka broker + Schema Registry chạy trong Docker

**Services:** `zookeeper`, `kafka`, `schema-registry`

**Verify checklist:**
- [ ] ZooKeeper healthy: `echo ruok | nc SERVER_IP 2181` → `imok`
- [ ] Kafka broker healthy: topics list không lỗi
- [ ] Schema Registry API: `curl -s http://SERVER_IP:8081/subjects` → `[]`

---

### Phase 4 — GoldenGate Extract + Data Pump
**Mục tiêu:** CDC pipeline chạy từ Oracle Source → Kafka

**Thao tác:**
- Cấu hình Extract process (ext_rpt)
- Cấu hình Data Pump process (pump_rpt) với Kafka Handler
- Start Extract + Pump
- Verify dữ liệu vào Kafka topics

**Verify checklist:**
- [ ] Extract RUNNING: `GGSCI> INFO ext_rpt` → RUNNING
- [ ] Pump RUNNING: `GGSCI> INFO pump_rpt` → RUNNING
- [ ] Kafka topics tạo: `ogg.source_owner.*` topics xuất hiện
- [ ] Schema Registry có schemas: `curl http://SERVER_IP:8081/subjects` → có entries
- [ ] Trail files tạo: `ls -la /u01/ogg/dirdat/`

---

### Phase 5 — GoldenGate Replicat (Kafka → Oracle Dest)
**Mục tiêu:** Dữ liệu CDC từ Kafka apply vào Oracle Destination RPT_RAW

**Thao tác:**
- Tạo mirror tables trong RPT_RAW (chạy `02_create_raw_tables.sql`)
- Cấu hình Replicat process (rep_rpt) với Kafka consumer
- Start Replicat
- Verify dữ liệu end-to-end

**Verify checklist:**
- [ ] RPT_RAW tables tạo: `SELECT TABLE_NAME FROM ALL_TABLES WHERE OWNER = 'RPT_RAW'`
- [ ] Replicat RUNNING: `GGSCI> INFO rep_rpt` → RUNNING
- [ ] Dữ liệu replicate: `SELECT COUNT(*) FROM rpt_raw.<table>` → có dữ liệu
- [ ] Latency < 30 giây: `GGSCI> LAG rep_rpt`
- [ ] No discard records: kiểm tra discard file trống

---

### Phase 6 — Oracle Destination Logic (MViews, PL/SQL, Scheduler)
**Mục tiêu:** Tính toán thống kê tự động, quản lý kỳ báo cáo

**Thao tác:**
- Tạo MView logs: `03_create_mview_logs.sql`
- Tạo Materialized Views: `04_create_mviews.sql`
- Tạo PL/SQL packages: `05_create_packages.sql`
- Tạo Scheduler jobs: `06_create_scheduler_jobs.sql`

**Verify checklist:**
- [ ] MViews tạo: `SELECT MVIEW_NAME FROM ALL_MVIEWS WHERE OWNER = 'RPT_STAT'`
- [ ] MView refresh OK: `EXEC DBMS_MVIEW.REFRESH('RPT_STAT.mv_cases_by_court_month', 'F')`
- [ ] PL/SQL compile OK: `SELECT STATUS FROM ALL_OBJECTS WHERE OBJECT_NAME LIKE 'PKG_%'` → VALID
- [ ] Scheduler jobs: `SELECT JOB_NAME, STATE FROM ALL_SCHEDULER_JOBS WHERE JOB_NAME LIKE 'JOB_%'`

---

### Phase 7 — Security Layer (OLS, VPD, TDE)
**Mục tiêu:** Bảo mật đa cấp hoạt động

**Thao tác:**
- Setup Oracle Label Security: `07_setup_ols.sql`
- Setup VPD policies: `08_setup_vpd.sql`
- Setup TDE encryption: `09_setup_tde.sql`
- Setup Unified Audit: `10_setup_audit.sql`

**Verify checklist:**
- [ ] OLS policy active: `SELECT POLICY_NAME, STATUS FROM DBA_SA_POLICIES`
- [ ] VPD policy active: `SELECT * FROM DBA_POLICIES WHERE OBJECT_OWNER = 'RPT_RAW'`
- [ ] TDE tablespace encrypted: `SELECT TABLESPACE_NAME, ENCRYPTED FROM DBA_TABLESPACES`
- [ ] Audit trail recording: `SELECT COUNT(*) FROM UNIFIED_AUDIT_TRAIL WHERE EVENT_TIMESTAMP > SYSDATE - 1`
- [ ] Row filtering works: query cùng bảng với 2 users khác nhau → kết quả khác nhau

---

### Phase 8 — MinIO Backup Infrastructure
**Mục tiêu:** MinIO chạy, buckets tạo, WORM lock bật

**Services:** `minio`, `minio-mc` (init job)

**Init job tạo 6 buckets:**
- `rman-full`, `rman-incr`, `rman-archlog`, `ogg-trails`, `kafka-config`, `oracle-config`

**Verify checklist:**
- [ ] MinIO Console: `http://SERVER_IP:9001` → login OK
- [ ] 6 buckets tồn tại
- [ ] WORM lock enabled trên mỗi bucket
- [ ] RMAN backup test: chạy thủ công, verify file trên MinIO
- [ ] Trail archive test: upload trail file, verify

---

### Phase 9 — Superset BI
**Mục tiêu:** Superset kết nối Oracle Destination, hiển thị dữ liệu

**Services:** `superset`, `superset-init` (init job)

**Connection string:** `oracle+cx_oracle://rpt_stat:<password>@<ORACLE_DEST_HOST>:<PORT>/RPDB`

**Verify checklist:**
- [ ] Superset UI: `http://SERVER_IP:8088` → login OK
- [ ] Database connection to Oracle → Test Connection passed
- [ ] Query RPT_STAT MViews → dữ liệu hiển thị
- [ ] OLS/VPD filtering hoạt động qua Superset (login với user khác nhau → dữ liệu khác nhau)

---

### Phase 10 — Oracle Data Guard (HA/DR)
**Mục tiêu:** Active Standby chạy, redo shipping hoạt động

**Thao tác:**
- Tạo Standby database (RMAN duplicate)
- Cấu hình Data Guard Broker
- Enable Fast-Start Failover
- Setup Observer

**Verify checklist:**
- [ ] Standby database open READ ONLY: `SELECT OPEN_MODE FROM V$DATABASE` → READ ONLY WITH APPLY
- [ ] Redo apply: `SELECT APPLIED_SCN FROM V$MANAGED_STANDBY_LOG`
- [ ] Data Guard status: `DGMGRL> SHOW CONFIGURATION` → SUCCESS
- [ ] Failover test: switchover → verify → switchback

---

### Phase 11 — Monitoring (OEM + Prometheus/Grafana)
**Mục tiêu:** Giám sát toàn bộ hệ thống, cảnh báo hoạt động

**Thao tác:**
- Cài đặt OEM 13c (hoặc sử dụng GGSCI cho dev)
- Deploy Prometheus + Grafana (Docker)
- Cấu hình Kafka JMX exporter
- Setup alert rules

**Verify checklist:**
- [ ] OEM Console: `https://SERVER_IP:7802` → login OK (production)
- [ ] GGSCI monitoring: `INFO ALL`, `LAG ext_rpt`, `LAG rep_rpt` (dev)
- [ ] Grafana: `http://SERVER_IP:3000` → Kafka dashboard có dữ liệu
- [ ] Alert test: stop Replicat → verify cảnh báo P1 được gửi

---

## 17. So sánh kiến trúc cũ vs mới

| Tiêu chí | Kiến trúc cũ (Data Lakehouse) | Kiến trúc mới (Oracle-centric) |
|---|---|---|
| **Số thành phần** | 13+ | 6 chính |
| **Skills cần thiết** | Oracle, Kafka, Trino SQL, dbt, Airflow, Flink, Hive, PostgreSQL, Superset | Oracle DBA, GoldenGate, Kafka cơ bản |
| **Transform engine** | dbt-trino + Apache Flink | Oracle Materialized Views + PL/SQL |
| **Scheduling** | Apache Airflow (Python DAGs) | Oracle Scheduler (built-in) |
| **Security model** | Phân tán (bảo mật từng hệ thống riêng) | Tập trung (OLS + VPD + TDE + DB Vault) |
| **Latency** | 5-15 phút (batch) / < 1 phút (streaming) | < 30 giây (GoldenGate CDC) |
| **DR** | Rất phức tạp | Oracle Data Guard (1 solution) |
| **RAM (dev)** | ~26 GB (không đủ) | ~12 GB (Oracle + Kafka + BI) |
| **Troubleshooting** | Trace qua 5+ hệ thống | Trace qua 3 hệ thống |
| **Bàn giao** | 2-4 tuần training | 1-2 tuần training |
| **Chi phí license** | Thấp (open-source) | Cao hơn (Oracle DB + GoldenGate) |
| **Flexibility** | Cao | Trung bình (Oracle lock-in) |

### Trade-offs chấp nhận

| Mất | Được |
|---|---|
| Trino federation (query nhiều nguồn) | Đơn giản — chỉ query Oracle |
| dbt version control cho transforms | Oracle MViews — native, fast refresh |
| Airflow DAG visualization | Oracle Scheduler — ít flexible nhưng built-in |
| Flink streaming processing | GoldenGate CDC — simpler, lower latency |
| Iceberg time travel | Oracle Flashback — tương đương |
| Open-source flexibility | Oracle ecosystem consistency & security |

### Rủi ro & Giảm thiểu

| # | Rủi ro | Xác suất | Impact | Giảm thiểu |
|---|---|---|---|---|
| R1 | Oracle license cost overrun | Trung bình | Cao | Xác nhận license coverage trước; dùng Oracle SE2 nếu đủ |
| R2 | GoldenGate config complexity | Trung bình | TB | Đào tạo chuyên sâu; document chi tiết; OEM monitoring |
| R3 | Single vendor lock-in | Thấp | TB | Kafka buffer cho phép thay thế destination DB |
| R4 | MView refresh impact performance | Trung bình | TB | Fast Refresh ưu tiên; Complete chạy off-peak |
| R5 | GoldenGate lag under high load | Thấp | Cao | Coordinated Replicat; tối ưu batch size |
| R6 | Schema change breaks pipeline | Trung bình | Cao | Schema Registry + DDL replication; test trước |

---

## 18. Offline Image Transfer Workflow

### 18.1 Pull & Save (trên PC Fedora — có internet)

```bash
# ===== Kafka Stack =====
docker pull apache/kafka:3.9.0
docker pull zookeeper:3.8
docker pull confluentinc/cp-schema-registry:7.6.1
docker save apache/kafka:3.9.0 zookeeper:3.8 \
  confluentinc/cp-schema-registry:7.6.1 | gzip > kafka-stack.tar.gz

# ===== MinIO =====
docker pull minio/minio:latest && docker pull minio/mc:latest
docker save minio/minio:latest minio/mc:latest | gzip > minio.tar.gz

# ===== Superset =====
docker pull apache/superset:3.1.0
docker save apache/superset:3.1.0 | gzip > superset.tar.gz

# ===== Monitoring (optional) =====
docker pull prom/prometheus:latest && docker pull grafana/grafana:latest
docker save prom/prometheus:latest grafana/grafana:latest | gzip > monitoring.tar.gz
```

### 18.2 Oracle Software (tải thủ công từ oracle.com)

```
Tải về PC:
├── oracle-database-ee-19c-linux.x86_64.rpm    # Oracle DB 19c installer
├── oracle-goldengate-21c-linux.x86_64.zip     # GoldenGate 21c
├── oracle-em-13c-linux.x86_64.bin              # OEM 13c (optional)
└── ojdbc11.jar                                  # Oracle JDBC driver
```

### 18.3 Transfer & Load (trên Server — qua SCP)

```bash
# Transfer tất cả
scp kafka-stack.tar.gz minio.tar.gz superset.tar.gz \
    oracle-*.rpm oracle-goldengate-*.zip ojdbc11.jar \
    user@192.168.1.100:/opt/reporting/images/

# SSH vào server
ssh user@192.168.1.100

# Load Docker images
docker load < /opt/reporting/images/kafka-stack.tar.gz
docker load < /opt/reporting/images/minio.tar.gz
docker load < /opt/reporting/images/superset.tar.gz

# Verify
docker images | grep -E "kafka|zookeeper|schema-registry|minio|superset"

# Oracle installer: cài theo Oracle documentation
# GoldenGate: unzip và chạy installer
# JDBC driver: copy to /opt/reporting/drivers/
cp /opt/reporting/images/ojdbc11.jar /opt/reporting/drivers/
```