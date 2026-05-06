# Production Architecture Review - KIEN_TRUC_HE_THONG.md

Source reviewed: `KIEN_TRUC_HE_THONG.md`

Review scope: Oracle OLTP source, Debezium CDC, Kafka, MinIO staging/lake storage, Spark/Flink processing, Hive Metastore plus Apache Iceberg, Trino query serving, Web Portal/API/JasperReports/Superset, and the stated monitoring stack.

## 1. Executive Summary

The proposed platform is a CDC-driven lakehouse and data warehouse for court-domain operational data. Oracle remains the system of record. Debezium captures redo/archive log changes into Kafka. Kafka buffers and decouples ingestion. MinIO replaces Oracle staging as low-cost object storage. Spark or Flink transforms raw CDC files into Apache Iceberg tables. Trino exposes curated data to the portal, backend APIs, JasperReports, and optional Superset.

The strongest decision is replacing Oracle staging with object storage plus open table format. That reduces Oracle licensing pressure, improves parallel processing, and supports replay. The design is appropriate for scalable analytics if production controls are added.

Current maturity is between conceptual and logical architecture. It lacks several production-grade controls: orchestration, data contracts, schema registry, data quality gates, governance/catalog ownership, security model, secrets management, CI/CD, DR, cost controls, and operational runbooks. These gaps are significant because the domain likely contains sensitive judicial and personal data.

Target outcome should be a governed lakehouse with explicit Bronze/Silver/Gold layers, idempotent CDC processing, Iceberg ACID tables, Trino serving, metric-certified data marts, and full DataOps controls.

## 2. Architecture Overview

Current data flow:

```text
Oracle OLTP
  -> Oracle redo/archive logs
  -> Debezium Oracle Connector on Kafka Connect
  -> Kafka topics: DB_CHANGE.<TABLE>, SCHEMA_CHANGE, AUDIT
  -> Kafka S3 Sink or Flink sink
  -> MinIO raw zone in Parquet/Avro
  -> Spark/Flink validation, CDC merge, standardization
  -> Iceberg tables on MinIO using Hive Metastore or Iceberg REST Catalog
  -> Trino distributed SQL
  -> Portal, Backend API, JasperReports, Superset
```

Recommended production flow:

```text
Oracle OLTP
  -> Debezium CDC with schema registry and connector offset backup
  -> Kafka with topic governance, retention, DLQ, ACLs, monitoring
  -> MinIO Bronze raw immutable CDC
  -> Spark/Flink DQ and CDC normalization
  -> Iceberg Silver conformed current/history tables
  -> Iceberg Gold dimensional marts and KPI aggregates
  -> Trino semantic/user-facing schemas
  -> BI, reports, APIs, ML/export consumers
  -> catalog, lineage, audit, monitoring, CI/CD across all layers
```

The platform should separate data plane, metadata plane, control plane, and security plane. The current plan mostly defines data plane components.

## 3. Technology Stack Breakdown


| Technology                | Role in plan                                  | Layer                     | Connections and exchanged data                                           | Dependencies                                                      | Alternatives                                             | Main risks                                                                                        |
| ------------------------- | --------------------------------------------- | ------------------------- | ------------------------------------------------------------------------ | ----------------------------------------------------------------- | -------------------------------------------------------- | ------------------------------------------------------------------------------------------------- |
| Oracle Database           | OLTP source and source of truth               | Source                    | Emits redo/archive logs read by Debezium                                 | Supplemental logging, archive log retention, connector privileges | SQL Server, PostgreSQL, application events               | Source schema changes, archive log purge before CDC catch-up, operational impact if misconfigured |
| Oracle Redo/Archive Logs  | CDC source feed                               | Source/CDC                | Provides ordered committed changes with SCN                              | Database logging config                                           | GoldenGate, native replication                           | Retention must exceed worst-case outage                                                           |
| Debezium Oracle Connector | Log-based CDC via LogMiner                    | CDC                       | Reads Oracle logs, writes JSON events with op/before/after/SCN/commit_ts | Kafka Connect, Oracle privileges, offset storage                  | Oracle GoldenGate, Flink CDC, Qlik Replicate, StreamSets | At-least-once duplicates, snapshot complexity, DDL handling, LogMiner performance                 |
| Kafka Connect             | Runtime for Debezium and S3 Sink              | CDC/ingestion             | Runs connectors, stores configs/status/offsets                           | Kafka cluster, connector plugins                                  | Airbyte, NiFi, custom services                           | Connector config drift, offset loss, weak deployment automation                                   |
| Apache Kafka              | Streaming backbone and buffer                 | Streaming                 | Receives CDC topics, serves sinks and consumers                          | Brokers, Zookeeper/KRaft, storage, ACLs                           | Pulsar, Redpanda, cloud event hubs                       | Partition strategy, retention cost, ordering only per partition, poison messages                  |
| Kafka topics              | `DB_CHANGE.<TABLE>`, `SCHEMA_CHANGE`, `AUDIT` | Streaming                 | Carry table CDC, DDL, audit metadata                                     | Naming standards, retention policy                                | Domain event topics                                      | Topic explosion, uncontrolled schema evolution                                                    |
| MinIO                     | S3-compatible object storage                  | Landing/lake storage      | Receives raw files, stores validated and warehouse data                  | Distributed MinIO, disks, TLS, IAM, backup                        | AWS S3, Azure ADLS, GCS, Ceph                            | Self-managed HA, data loss if erasure coding/backup weak, object listing bottlenecks              |
| S3/S3A                    | Object storage protocol/client                | Integration               | Spark/Flink/Trino/Hive read and write MinIO                              | Hadoop AWS libraries, credentials                                 | Native cloud SDKs                                        | Credential leakage, inconsistent client configs                                                   |
| Parquet                   | Columnar storage format                       | Raw/warehouse             | Stores CDC files and Iceberg data files                                  | Schema handling, compression                                      | ORC, Avro                                                | Small files, nested schema complexity                                                             |
| Avro                      | Optional row/event format                     | Raw/streaming             | Captures CDC payloads with schema                                        | Schema registry recommended                                       | JSON, Protobuf                                           | Less BI-friendly than Parquet                                                                     |
| Snappy                    | Compression for Parquet                       | Storage                   | Reduces file size, keeps CPU moderate                                    | Parquet writers                                                   | ZSTD, GZIP                                               | Lower compression than ZSTD                                                                       |
| Apache Spark              | Batch/micro-batch processing                  | Processing/transformation | Reads MinIO raw, writes Iceberg tables                                   | Cluster manager, Iceberg runtime, S3A                             | Flink, Beam, Databricks                                  | Job tuning, small files, slow low-latency CDC                                                     |
| Apache Flink              | Streaming processing                          | Processing/transformation | Reads Kafka/MinIO, writes files/Iceberg                                  | Checkpoints, state backend, HA                                    | Spark Structured Streaming, Kafka Streams                | Operational complexity, state recovery design                                                     |
| Hive Metastore            | Table metadata catalog option                 | Metadata                  | Stores table/database metadata for Iceberg/Trino                         | Metastore DB, service HA                                          | Iceberg REST Catalog, Nessie, Glue, Unity Catalog        | Legacy API, weak governance, HA required                                                          |
| Apache Iceberg            | ACID table format on MinIO                    | Lakehouse/DWH             | Manages snapshots, manifests, schema evolution, partition evolution      | Catalog, object storage, writers/readers                          | Delta Lake, Apache Hudi                                  | Metadata growth, compaction required, concurrent writer rules                                     |
| Iceberg REST Catalog      | Catalog option in plan                        | Metadata                  | Catalog API for Iceberg clients                                          | Backend DB/service HA                                             | Hive Metastore, Nessie                                   | Must be selected and operated explicitly                                                          |
| Trino                     | Distributed SQL query engine                  | Serving/query             | Reads Iceberg via catalog and MinIO, exposes JDBC/REST                   | Coordinators/workers, catalog config                              | Spark SQL, Dremio, StarRocks, ClickHouse                 | High concurrency tuning, memory spill, security integration                                       |
| JDBC                      | BI/report connection protocol                 | Serving                   | JasperReports/Portal/API connect to Trino                                | Drivers, connection pools                                         | ODBC, REST, Arrow Flight                                 | Long queries can overload Trino                                                                   |
| REST API                  | Application serving interface                 | Serving                   | Backend exposes curated data to applications                             | Auth, caching, rate limits                                        | GraphQL, gRPC                                            | API semantics can bypass metric governance                                                        |
| Web Portal                | User-facing application                       | Presentation              | Queries Backend API or Trino-mediated services                           | IAM, API gateway                                                  | Custom BI portal                                         | Must not directly access raw data                                                                 |
| Backend API               | Business service layer                        | Serving                   | Applies auth, business rules, caching                                    | Trino/JDBC, JWT/OAuth2, cache                                     | Direct BI only                                           | Needs workload isolation from BI                                                                  |
| JWT/OAuth2                | Authentication pattern mentioned              | Security                  | Issues and validates user/service tokens                                 | IdP, token lifecycle                                              | OIDC/SAML, Kerberos                                      | Must map identities to data roles                                                                 |
| JasperReports             | Pixel-perfect operational reports             | BI/reporting              | Connects to Trino via JDBC                                               | Report server, templates                                          | Power BI Paginated Reports, BIRT                         | Heavy parameterized queries, report sprawl                                                        |
| Superset                  | Optional self-service BI                      | BI/reporting              | Connects to Trino SQL datasets                                           | Auth, semantic dataset definitions                                | Power BI, Tableau, Metabase                              | Weak governance if users build uncertified metrics                                                |
| Kubernetes                | Production runtime option                     | Infrastructure            | Runs Kafka Connect, Spark/Flink, Trino, MinIO, services                  | Storage, networking, operators                                    | VMs, managed services                                    | Stateful ops complexity                                                                           |
| Docker Compose            | Local/non-prod runtime                        | Infrastructure            | Runs stack for development/demo                                          | Docker host                                                       | Kubernetes dev namespaces                                | Not production-grade                                                                              |
| Prometheus                | Metrics collection                            | Observability             | Scrapes exporters/JMX metrics                                            | Exporters, retention                                              | VictoriaMetrics, Datadog                                 | Cardinality and retention management                                                              |
| Grafana                   | Dashboard/alert visualization                 | Observability             | Reads Prometheus and logs metrics                                        | Datasources, alert rules                                          | Kibana, Datadog                                          | Dashboards without actionable alerts                                                              |
| JMX                       | Java metrics interface                        | Observability             | Exposes Kafka/Debezium/Trino JVM metrics                                 | JMX exporter                                                      | OpenTelemetry                                            | Security and port exposure                                                                        |
| Kafka UI                  | Kafka operational UI                          | Observability/ops         | Shows topics, consumer lag, connectors                                   | Kafka ACLs                                                        | AKHQ, Confluent Control Center                           | Admin access must be restricted                                                                   |
| MinIO Console             | Storage operations UI                         | Observability/ops         | Shows buckets, usage, policies                                           | MinIO admin creds                                                 | S3 Storage Lens equivalents                              | Admin plane must be isolated                                                                      |
| Spark UI                  | Job diagnostics                               | Observability/ops         | Shows stages, executors, failures                                        | Spark history server                                              | Databricks UI                                            | Sensitive query data may appear                                                                   |
| Flink Dashboard           | Streaming job diagnostics                     | Observability/ops         | Shows checkpoints, lag, state, failures                                  | Flink HA                                                          | Managed Flink UI                                         | Expose only to operators                                                                          |
| Trino UI                  | Query diagnostics                             | Observability/ops         | Shows running queries and worker health                                  | Trino auth                                                        | Commercial query monitors                                | Query text may contain sensitive filters                                                          |


Missing but recommended technologies: orchestrator such as Airflow or Dagster, data quality tool such as Great Expectations or Soda, schema registry such as Apicurio or Confluent Schema Registry, catalog/governance tool such as OpenMetadata/DataHub/Apache Atlas, secrets manager such as Vault or Kubernetes Secrets with external KMS, IaC such as Terraform/Helm, CI/CD such as GitLab CI/GitHub Actions/Jenkins, and centralized logging such as Loki or OpenSearch.

## 4. Component-by-Component Design


| Component             | Responsibility                                      | Input and output                                 | Format/pattern                            | Security                                              | Failure/scaling/ownership                                   |
| --------------------- | --------------------------------------------------- | ------------------------------------------------ | ----------------------------------------- | ----------------------------------------------------- | ----------------------------------------------------------- |
| Source systems        | Maintain operational court transactions             | Business writes in, redo/archive logs out        | OLTP relational                           | DB least privilege, audit source access               | DBAs own; archive retention must cover CDC outage           |
| CDC layer             | Capture committed changes without source query load | Oracle logs in, Kafka CDC events out             | Log-based CDC, at-least-once              | Connector service account, encrypted DB/Kafka traffic | Data platform owns; retry connector, backup offsets         |
| Streaming layer       | Buffer and decouple producers/consumers             | CDC events in, consumer streams out              | Partitioned topics by stable business key | Kafka ACLs, TLS, SASL/OIDC/Kerberos                   | Platform owns; scale partitions/brokers; DLQ poison records |
| Landing/raw zone      | Preserve immutable source events                    | Kafka events in, raw files out                   | Append-only Parquet/Avro                  | Restricted to platform engineers                      | Reprocess from raw; manage small files and retention        |
| Bronze layer          | Formalize raw CDC tables with metadata              | Raw events in, Bronze Iceberg or files out       | Append-only, source-shaped                | Platform/domain engineers                             | Add dedupe keys; replayable                                 |
| Silver layer          | Clean, standardized, conformed data                 | Bronze in, current/history business entities out | Iceberg tables, SCD/history               | Domain analyst access by policy                       | DQ gates and quarantine; domain data owners                 |
| Gold layer            | Analytics-ready marts and aggregates                | Silver in, facts/dims/KPI tables out             | Iceberg dimensional model                 | BI-approved roles                                     | Business owners certify metrics                             |
| DWH layer             | Serve governed analytical model                     | Gold tables in, Trino schemas out                | Star schemas, aggregates                  | RLS/CLS/masking                                       | DWH team owns performance and SLAs                          |
| Lakehouse storage     | Durable storage for all layers                      | Files and Iceberg metadata                       | MinIO buckets, Parquet, Iceberg metadata  | TLS, SSE/KMS, bucket policies                         | Storage/platform owns capacity, backup, lifecycle           |
| Metadata catalog      | Central table/business metadata                     | Technical metadata, owners, glossary             | Catalog APIs                              | Role-based catalog visibility                         | Missing in plan; governance team owns                       |
| Data quality          | Validate schema and business rules                  | Pipeline data in, pass/fail/quarantine out       | Declarative checks                        | DQ results visible to owners                          | Missing in plan; domain owners fix failed rules             |
| Transformation layer  | Apply CDC merge and modeling logic                  | Raw/Bronze in, Silver/Gold out                   | Spark/Flink SQL/jobs                      | Service identities by layer                           | Use idempotent writes and checkpointing                     |
| Orchestration layer   | Schedule and govern workflows                       | DAGs/jobs in, task state/alerts out              | DAG-based                                 | Separate prod deploy rights                           | Missing in plan; required for backfills and SLAs            |
| Semantic layer        | Define KPIs and business terms                      | Gold tables in, metrics out                      | dbt metrics/Superset datasets/custom API  | Metric certification                                  | Missing in plan; business/data product owners               |
| BI/reporting          | Human analytics and reports                         | Trino/semantic data in, reports out              | JDBC SQL, cached dashboards               | User SSO, RLS, no raw access                          | BI team owns report lifecycle                               |
| ML/advanced analytics | Optional predictive/analytics workloads             | Silver/Gold/features in, models out              | Feature tables/notebooks/jobs             | Separate sandbox and PII controls                     | Missing; add only when use cases exist                      |
| Access/security       | Protect data and platform                           | Identities/policies in, decisions/audits out     | RBAC/ABAC/RLS/CLS                         | Central IdP and audit                                 | Missing; security owns standards                            |
| Observability         | Detect incidents and SLA misses                     | Metrics/logs/traces/events in                    | Prometheus/Grafana/log store              | Restricted ops visibility                             | Platform owns; runbooks required                            |
| CI/CD                 | Promote code and infra safely                       | Git changes in, deployments out                  | IaC, tests, approvals                     | Protected branches/secrets                            | Missing; DevOps/DataOps owns                                |


## 5. Data Flow Explanation

1. Court applications write transactions to Oracle OLTP tables such as case records, hearings, judgments, officers, and units.
2. Oracle supplemental logging writes before/after information to redo/archive logs. Archive retention must be longer than the maximum acceptable Debezium outage.
3. Debezium reads committed changes through LogMiner and emits events containing operation type, before/after values, SCN, commit timestamp, table name, and source metadata.
4. Kafka stores events in per-table topics such as `DB_CHANGE.VU_AN`, with partitioning by stable business key such as `MA_VU_AN`.
5. A raw sink writes Kafka events into MinIO. If Kafka S3 Sink is used, it is simple but mostly file-oriented. If Flink is used, preliminary validation, DLQ routing, and exactly-once checkpoint behavior are easier.
6. Bronze keeps immutable CDC events with metadata: source table, primary key, op, SCN, commit timestamp, Kafka topic/partition/offset, ingest timestamp, schema version, and source file path.
7. Data quality validates schema, required fields, duplicate event keys, timestamp sanity, referential expectations, and source volume/freshness. Failed records go to quarantine, not silent discard.
8. Silver applies CDC merge semantics into current and history tables. Deletes are represented explicitly with `is_deleted`, delete timestamp, and valid-time columns.
9. Gold builds dimensional marts: facts for cases/hearings/judgments and dimensions for officer, court/unit, time, case type, geography, and legal category.
10. Trino exposes only curated schemas to BI and APIs. Raw/Bronze should not be directly queryable by business users.
11. Lineage links Oracle SCN to Kafka offset, MinIO path, Iceberg snapshot ID, transformation job run, Trino table, and BI dashboard/report.
12. Failures are handled by connector retries, Kafka retention replay, DLQ/quarantine, idempotent Iceberg MERGE, orchestrator retries, and backfill DAGs.

## 6. Integration Design


| Integration             | Protocol                                  | Auth                            | Data/metadata exchanged                | Notes                                        |
| ----------------------- | ----------------------------------------- | ------------------------------- | -------------------------------------- | -------------------------------------------- |
| Oracle to Debezium      | JDBC plus LogMiner/log access             | Dedicated DB user               | Redo/archive changes, table metadata   | Use least privilege and encrypted connection |
| Debezium to Kafka       | Kafka producer API                        | Kafka service principal         | CDC JSON/Avro/Protobuf events          | Add schema registry and DLQ topics           |
| Kafka to MinIO          | Kafka Connect S3 Sink or Flink sink       | Kafka ACL plus MinIO access key | Raw CDC files and offsets              | Persist offset/partition in each record      |
| Spark/Flink to MinIO    | S3A                                       | Service account/key or STS      | Read raw, write Iceberg data files     | Use per-environment credentials              |
| Spark/Flink to catalog  | Hive Thrift or REST                       | Service identity                | Table metadata, snapshots              | Choose one catalog standard                  |
| Trino to catalog        | Iceberg connector                         | Service identity                | Table definitions/snapshots            | Enforce catalog-level access                 |
| Trino to MinIO          | S3A/S3 protocol                           | Restricted read credentials     | Parquet/metadata file reads            | Use TLS and bucket policies                  |
| BI/API to Trino         | JDBC/HTTP REST                            | SSO/OAuth2/JWT mapped to roles  | SQL queries and results                | Use connection pools and workload groups     |
| Orchestrator to engines | Kubernetes API, REST, JDBC, CLI operators | Service account                 | Job submissions and state              | Missing in current plan                      |
| Catalog to BI/dbt/Trino | APIs/connectors                           | Service identity                | lineage, schemas, descriptions, owners | Missing in current plan                      |


Network design should isolate storage, Kafka, metadata, and query planes in private networks. Only API/portal ingress should be public or user-facing. Admin UIs must be behind VPN/SSO.

## 7. Data Modeling Design

Recommended modeling approach:


| Layer  | Model                          | Purpose                          |
| ------ | ------------------------------ | -------------------------------- |
| Bronze | Source-aligned CDC event model | Full fidelity, replay, audit     |
| Silver | Conformed ODS plus history     | Clean entities and relationships |
| Gold   | Dimensional marts              | Fast analytics and governed KPIs |


Use dimensional modeling for reporting. Prefer star schemas for JasperReports and BI performance unless snowflaking is required for governed hierarchies.

Example Gold model:


| Table             | Type                | Grain                                             |
| ----------------- | ------------------- | ------------------------------------------------- |
| `FACT_VU_AN`      | Fact                | One row per case lifecycle event or case snapshot |
| `FACT_PHIEN_TOA`  | Fact                | One row per hearing/session                       |
| `FACT_PHAN_QUYET` | Fact                | One row per judgment/decision                     |
| `DIM_CANBO`       | SCD2 dimension      | Officer identity/version                          |
| `DIM_DON_VI`      | SCD2 dimension      | Court/unit version                                |
| `DIM_THOI_GIAN`   | Static dimension    | Calendar date                                     |
| `DIM_LOAI_AN`     | Reference dimension | Case/legal category                               |


SCD strategy:


| Entity                                       | Recommended handling                                                                |
| -------------------------------------------- | ----------------------------------------------------------------------------------- |
| Officers, units, geography, legal categories | SCD Type 2 with surrogate key, business key, `valid_from`, `valid_to`, `is_current` |
| Case status                                  | Event fact plus current snapshot for operational reporting                          |
| Deletes                                      | Soft-delete flags plus delete metadata                                              |
| Late-arriving changes                        | Merge by source SCN/commit timestamp, not ingest timestamp                          |


Partitioning should not use high-cardinality IDs alone. Use time partitions for facts, then Iceberg hidden partitioning/bucket or sort order on `MA_TOA_AN`, `MA_VU_AN`, status, and report period. Use compaction and clustering/sorting for common predicates.

Schema evolution should be contract-driven. Additive columns can flow automatically to Bronze. Silver/Gold require reviewed migrations and backward-compatible semantic changes.

## 8. Lakehouse Layering Strategy


| Layer       | Purpose                                       | Format                                | Quality                          | Retention                       | Access                             | Movement                 |
| ----------- | --------------------------------------------- | ------------------------------------- | -------------------------------- | ------------------------------- | ---------------------------------- | ------------------------ |
| Raw landing | Exact source event files from Kafka           | Parquet/Avro                          | Untrusted                        | 30-90 days or SLA-based         | Platform only                      | Sink writes from Kafka   |
| Bronze      | Immutable CDC event tables with metadata      | Iceberg preferred, Parquet acceptable | Schema-valid, dedup keys present | Long retention for audit/replay | Data engineers                     | Raw to Bronze validation |
| Silver      | Clean conformed entities, current and history | Iceberg                               | DQ-passed, standardized          | Business/legal retention        | Domain engineers, limited analysts | CDC MERGE and DQ gates   |
| Gold        | Curated marts and KPI aggregates              | Iceberg                               | Certified                        | Per reporting/audit rules       | BI/API/report users                | Dimensional transforms   |


The current plan has `raw/`, `validated/`, and `warehouse/`. Production design should rename or map them explicitly to Bronze/Silver/Gold to avoid ambiguous ownership and access.

## 9. Warehouse Serving Strategy

Curated data should be served from Gold schemas through Trino. Recommended user-facing schema layout:


| Schema             | Audience      | Contents                                     |
| ------------------ | ------------- | -------------------------------------------- |
| `gold_case_mart`   | BI/reporting  | Case, hearing, judgment facts and dimensions |
| `gold_ops_mart`    | Operations    | SLA, backlog, throughput, aging metrics      |
| `semantic_metrics` | Portal/API/BI | Certified KPI views and metric definitions   |
| `sandbox_<team>`   | Analysts      | Controlled exploration with quotas           |


Performance tactics: aggregate tables for high-use Jasper reports, materialized views where supported, sorted Iceberg tables by common filters, Trino resource groups, result caching in API/report layer, and query limits for ad hoc tools.

Metric governance should define one owner, formula, grain, filters, refresh SLA, and certification status for each KPI. Do not let Portal, JasperReports, and Superset each redefine the same metric independently.

## 10. Orchestration and Scheduling

The current plan does not specify an orchestrator. This is a must-have gap.

Recommended options:


| Option         | Fit                                                     |
| -------------- | ------------------------------------------------------- |
| Apache Airflow | Mature scheduling, backfills, dependency control        |
| Dagster        | Strong data asset model and lineage-aware orchestration |
| Prefect        | Simpler Python-first workflow operations                |


Required orchestration capabilities:


| Capability      | Design                                                                                  |
| --------------- | --------------------------------------------------------------------------------------- |
| Scheduling      | Time-based and event-driven DAGs for batch, streaming maintenance, compaction           |
| Dependencies    | Source readiness, Kafka lag thresholds, Bronze completion, DQ pass, Silver/Gold publish |
| Retries         | Bounded retries with exponential backoff and failure classification                     |
| Backfills       | Parameterized by date/SCN range, idempotent writes, separate compute queue              |
| SLAs            | Freshness targets per data product, alert before breach                                 |
| Version control | DAGs and configs in Git, deployed through CI/CD                                         |
| Environments    | Separate dev/staging/prod catalogs, buckets, Kafka topics, secrets                      |


## 11. Data Quality and Validation

The plan mentions validation only indirectly through `validated/`. A complete framework is required.


| Check type         | Example                                                                            |
| ------------------ | ---------------------------------------------------------------------------------- |
| Schema validation  | CDC event must match registered schema version                                     |
| Null checks        | Primary key, SCN, commit timestamp, op must be non-null                            |
| Duplicate checks   | Unique event key: source table plus primary key plus SCN plus op plus Kafka offset |
| Referential checks | Hearing must reference known case; officer/unit references valid for event date    |
| Freshness          | No table exceeds agreed lag from Oracle commit to Gold publish                     |
| Volume anomaly     | Daily case/hearing counts within expected band by court/unit                       |
| Business rules     | Case close date cannot precede open date                                           |
| Delete handling    | Delete events must update current state and history                                |


Failed records should go to quarantine Iceberg tables with reason codes, source metadata, owner, and remediation status. Critical DQ failures should block Gold publication. Non-critical failures may publish with scorecard warning.

## 12. Security and Governance

Current security is underdescribed. The plan mentions JWT/OAuth2 for API, but not platform-wide IAM, data access, encryption, masking, or audit.

Production controls:


| Area                  | Recommendation                                                                      |
| --------------------- | ----------------------------------------------------------------------------------- |
| IAM                   | Central IdP with OIDC/OAuth2; service accounts per component                        |
| RBAC                  | Roles by layer: platform_admin, data_engineer, domain_owner, analyst, report_viewer |
| ABAC                  | Optional attributes: court/unit, region, clearance, data classification             |
| Row-level security    | Filter by permitted court/unit or jurisdiction                                      |
| Column-level security | Restrict PII, judgment-sensitive fields, officer/person identifiers                 |
| Masking/tokenization  | Mask citizen IDs, names, phone, address where not needed                            |
| Encryption at rest    | MinIO SSE-KMS, encrypted Kafka disks, encrypted metadata DB                         |
| Encryption in transit | TLS for Oracle, Kafka, MinIO, Trino, UIs                                            |
| Secrets               | Vault or external secrets operator, no static secrets in config files               |
| Audit                 | Log data access, admin actions, policy changes, failed auth                         |
| Classification        | Public/internal/confidential/restricted labels in catalog                           |
| Least privilege       | No BI access to raw/Bronze; no broad MinIO keys shared across engines               |


Given the court domain, treat data as restricted by default until classified otherwise.

## 13. Metadata, Catalog, and Lineage

The plan has a simple lineage chain: `Oracle SCN -> Kafka Offset -> MinIO file path -> Iceberg Snapshot ID`. That is useful but incomplete.

Recommended metadata design:


| Metadata type        | Required content                                                                 |
| -------------------- | -------------------------------------------------------------------------------- |
| Technical metadata   | Schemas, partitions, Iceberg snapshots, file counts, job runs                    |
| Operational metadata | Pipeline run id, source SCN range, Kafka offsets, row counts, DQ results         |
| Business metadata    | Descriptions, glossary terms, KPI definitions, certified datasets                |
| Ownership metadata   | Data owner, steward, engineering owner, support channel                          |
| Lineage              | Source table to topic to file to Iceberg table to Trino view to report/dashboard |


Use OpenMetadata, DataHub, or Apache Atlas. Integrate with Kafka/Debezium, Spark/Flink jobs, Iceberg catalog, Trino, dbt if used, Superset, and Jasper report inventory. Add OpenLineage where possible for job-level lineage.

## 14. Observability and Monitoring

Current monitoring lists component metrics but not alerts, logs, traces, cost, incidents, or runbooks.

Required monitoring:


| Area           | Signals                                                                             |
| -------------- | ----------------------------------------------------------------------------------- |
| Pipeline       | Source lag, connector status, Kafka consumer lag, records processed, DQ failures    |
| Infrastructure | CPU, memory, disk, network, MinIO drive health, Kafka broker health                 |
| Query          | Trino queued/running queries, memory spill, failed queries, top users, slow reports |
| Storage        | Bucket growth, small-file count, Iceberg manifest count, compaction lag             |
| Freshness      | Oracle commit to Bronze/Silver/Gold latency                                         |
| Cost           | Compute hours, storage growth, query cost by team/data product                      |
| Logs/traces    | Kafka Connect, Spark/Flink, Trino, API, orchestrator logs with correlation IDs      |


Alerts should route by ownership: platform incidents to platform on-call, DQ failures to data product owners, KPI/report SLA failures to BI/data owners. Every critical alert needs a runbook.

## 15. Cost and Performance Optimization

Main cost risk is uncontrolled self-managed infrastructure growth: Kafka retention, MinIO raw retention, small files, Trino concurrency, and Spark/Flink overprovisioning.

Controls:


| Area               | Recommendation                                                                          |
| ------------------ | --------------------------------------------------------------------------------------- |
| Storage            | Lifecycle raw files, compact small files, use ZSTD where CPU allows, tier old snapshots |
| Iceberg            | Schedule snapshot expiration, orphan file cleanup, manifest rewrite, compaction         |
| Compute            | Autoscale Spark/Flink/Trino where possible, separate batch/backfill/ad hoc pools        |
| Query              | Partition pruning, sorted tables, aggregate marts, BI extracts/cache for heavy reports  |
| Kafka              | Retention by topic criticality, compression, partition sizing                           |
| Workload isolation | Separate Trino resource groups for API, Jasper, ad hoc BI, engineering                  |
| Chargeback         | Tag resources by domain, environment, data product, owner                               |


Avoid letting JasperReports run complex joins directly on raw dimensional tables during peak hours. Precompute report-ready aggregates.

## 16. DevOps, DataOps, and CI/CD

CI/CD is missing in the current plan.

Recommended operating model:


| Practice      | Design                                                                               |
| ------------- | ------------------------------------------------------------------------------------ |
| Git strategy  | Trunk-based or short-lived feature branches with protected main                      |
| IaC           | Terraform for infrastructure, Helm/Kustomize for Kubernetes deployments              |
| Pipeline code | Version Debezium configs, Kafka topics, Spark/Flink jobs, SQL models, DQ rules       |
| Testing       | Unit tests, SQL tests, DQ tests, contract tests, integration tests in staging        |
| Promotion     | Dev to staging to prod with approvals and automated validation                       |
| Rollback      | Revert deployment, restore previous connector config, Iceberg time travel for tables |
| Code review   | Required review for schema, security, DQ, and data model changes                     |
| Release       | Change calendar for source schema changes and Gold KPI changes                       |


## 17. Failure Handling and Disaster Recovery

Common failure scenarios:


| Failure                 | Impact                  | Handling                                                          |
| ----------------------- | ----------------------- | ----------------------------------------------------------------- |
| Debezium down           | CDC lag grows           | Restart connector, ensure archive logs retained, alert on SCN lag |
| Kafka broker failure    | Ingestion degraded      | Replication factor >= 3, ISR monitoring                           |
| Poison CDC event        | Sink/job failure        | DLQ with reason and replay workflow                               |
| MinIO node/disk failure | Storage risk            | Distributed MinIO erasure coding, disk replacement runbook        |
| Spark/Flink job failure | Silver/Gold stale       | Checkpointing, idempotent MERGE, orchestrator retry               |
| Trino overload          | BI/API slow             | Resource groups, autoscale workers, cache/report aggregates       |
| Catalog outage          | Table reads/writes fail | HA metastore/catalog DB, backups                                  |
| Bad Gold publish        | Wrong reporting         | Iceberg rollback/time travel, publish gates                       |


RPO/RTO targets must be set. Suggested starting targets: Bronze RPO <= 15 minutes, Silver/Gold RPO per SLA, Trino serving RTO <= 2 hours, full platform DR RTO 4-24 hours depending criticality. Multi-region is needed only if reporting is mission-critical during regional outage; otherwise start with offsite backups and tested restore.

## 18. Scalability Review


| Dimension            | Current scaling mechanism      | Production concern                                         |
| -------------------- | ------------------------------ | ---------------------------------------------------------- |
| Storage              | Add MinIO nodes                | Need erasure coding, capacity planning, lifecycle policies |
| Streaming            | Add Kafka partitions/consumers | Partition keys must preserve per-entity ordering           |
| Batch processing     | Add Spark executors            | Avoid small files and shuffle bottlenecks                  |
| Streaming processing | Add Flink task slots           | State backend and checkpoint storage must scale            |
| BI concurrency       | Add Trino workers              | Need resource groups and query governance                  |
| Metadata             | Iceberg snapshots/manifests    | Need compaction and snapshot expiration                    |
| Governance           | Not specified                  | Need catalog automation and domain ownership               |
| Teams                | Not specified                  | Need data product ownership and release standards          |


## 19. Architecture Gaps and Risks


| Risk                                     | Severity | Impact                                         | Mitigation                                                       | Priority |
| ---------------------------------------- | -------- | ---------------------------------------------- | ---------------------------------------------------------------- | -------- |
| No orchestrator                          | High     | Manual operations, weak backfills, missed SLAs | Add Airflow or Dagster                                           | P0       |
| No schema registry/data contracts        | High     | Breaking source changes corrupt pipelines      | Add registry and compatibility rules                             | P0       |
| At-least-once CDC duplicates             | High     | Incorrect facts/KPIs                           | Idempotent merge by PK/SCN/op/offset                             | P0       |
| Security model incomplete                | Critical | Sensitive court data exposure                  | IAM, RBAC/ABAC, RLS/CLS, masking, audit                          | P0       |
| MinIO HA/backup unspecified              | High     | Data loss/outage                               | Distributed erasure coding, replication, backups, restore tests  | P0       |
| Hive Metastore vs REST Catalog undecided | Medium   | Integration drift                              | Select one production catalog standard                           | P1       |
| Data quality vague                       | High     | Bad reports and low trust                      | DQ framework, quarantine, scorecards                             | P0       |
| No CI/CD/IaC                             | High     | Config drift and unsafe releases               | GitOps/IaC pipelines                                             | P1       |
| No semantic metric governance            | Medium   | Conflicting KPIs across Portal/Jasper/Superset | Certified semantic layer                                         | P1       |
| Raw/Bronze/Silver/Gold ambiguous         | Medium   | Access/ownership confusion                     | Formal layer definitions and policies                            | P1       |
| Operational monitoring incomplete        | Medium   | Slow incident response                         | Alerts, logs, runbooks, on-call                                  | P1       |
| Self-managed stack complexity            | Medium   | High ops burden                                | Use operators, managed services where allowed, standard runbooks | P2       |


## 20. Recommended Improvements

Must-have:


| Improvement                                   | Reason                                              |
| --------------------------------------------- | --------------------------------------------------- |
| Define Bronze/Silver/Gold explicitly          | Clarifies quality, retention, access, ownership     |
| Add orchestrator                              | Required for dependencies, SLAs, retries, backfills |
| Add schema registry and data contracts        | Prevents uncontrolled schema breakage               |
| Add DQ framework and quarantine               | Protects Gold/reporting trust                       |
| Implement security model                      | Required for sensitive judicial/PII data            |
| Design HA/backup/DR for MinIO, Kafka, catalog | Prevents unrecoverable platform failure             |
| Implement idempotent CDC merge                | Correctness under at-least-once delivery            |


Should-have:


| Improvement                    | Reason                                      |
| ------------------------------ | ------------------------------------------- |
| Adopt catalog/lineage platform | Discoverability and impact analysis         |
| Add CI/CD and IaC              | Repeatable deployments                      |
| Add Trino workload isolation   | Protect API and reports from ad hoc queries |
| Add Iceberg maintenance jobs   | Controls cost and performance               |
| Define data product ownership  | Clear accountability                        |


Nice-to-have:


| Improvement                 | Reason                                     |
| --------------------------- | ------------------------------------------ |
| Add ML feature layer        | Only after analytics foundation is stable  |
| Add self-service sandbox    | Improves analytics agility with guardrails |
| Add data mesh-style domains | Useful as teams and domains grow           |
| Add active-active DR        | Only if business continuity requires it    |


## 21. Target Architecture Recommendation

Final recommended components:

```text
Oracle OLTP
Debezium Oracle Connector on Kafka Connect
Kafka with schema registry, ACLs, retention, DLQ
MinIO distributed object storage with TLS, KMS, lifecycle, backup
Bronze Iceberg raw CDC tables
Spark/Flink transformation jobs
Silver Iceberg conformed ODS/history tables
Gold Iceberg dimensional marts and aggregates
Iceberg REST Catalog or HA Hive Metastore
Trino with resource groups and governed catalogs
Portal/API/JasperReports/Superset through semantic schemas
Airflow or Dagster orchestration
OpenMetadata/DataHub/Atlas catalog and lineage
Great Expectations/Soda or custom DQ rules
Prometheus/Grafana plus centralized logs
Terraform/Helm plus CI/CD
Vault/external secrets plus IdP integration
```

Recommended security model: central identity, service accounts per component, TLS everywhere, MinIO bucket policies by layer, Trino catalog/schema/table policies, RLS by court/unit, CLS/masking for PII, and full audit logging.

Recommended governance model: every dataset has owner, steward, classification, SLA, DQ rules, lineage, glossary terms, and certification state. Gold KPIs require business approval.

Recommended operating model: platform team owns infrastructure, data engineering owns pipelines, domain data owners own quality and definitions, BI team owns reports, security team owns policies and audit.

## 22. Architecture Diagram Description

```text
[Oracle OLTP]
  -- redo/archive logs, SCN -->
[Debezium Oracle Connector / Kafka Connect]
  -- CDC events with schema version -->
[Kafka: DB_CHANGE.*, SCHEMA_CHANGE, AUDIT]
  -- raw sink, offsets -->
[MinIO Raw Landing]
  -- validation and metadata enrichment -->
[Bronze Iceberg CDC Tables]
  -- DQ gates, CDC merge, standardization -->
[Silver Iceberg Conformed Entities and History]
  -- dimensional transforms and aggregates -->
[Gold Iceberg Data Marts]
  -- catalog metadata/snapshots -->
[Iceberg Catalog: REST or Hive Metastore]
  -- table metadata to engines -->
[Trino]
  -- governed SQL/JDBC/REST -->
[Portal] [Backend API] [JasperReports] [Superset]

[Airflow/Dagster] controls Debezium checks, Spark/Flink jobs, DQ, compaction, publication, backfills.
[OpenMetadata/DataHub/Atlas] receives metadata and lineage from Kafka, Spark/Flink, Iceberg, Trino, BI.
[Prometheus/Grafana/Logs] monitors all components and sends alerts to owners.
[IdP/Vault/KMS] provides identity, secrets, encryption, and policy enforcement.
```

## 23. Questions and Assumptions

Assumptions:


| Assumption                                          | Why it matters                                           |
| --------------------------------------------------- | -------------------------------------------------------- |
| Oracle is the authoritative system of record        | CDC correctness depends on source keys and logs          |
| Data includes sensitive judicial and personal data  | Security and audit must be strict                        |
| MinIO is self-managed                               | HA, backup, and operations are internal responsibilities |
| Reporting latency target is minutes, not sub-second | Kafka to MinIO batch flush is acceptable                 |
| Trino is the primary SQL serving engine             | BI/API performance depends on Trino governance           |


Open questions:


| Question                                                                         | Decision affected                                  |
| -------------------------------------------------------------------------------- | -------------------------------------------------- |
| What are required RPO/RTO and data freshness SLAs by report?                     | DR, Kafka retention, orchestration                 |
| What is the expected data volume, daily change rate, and peak query concurrency? | Kafka partitions, MinIO sizing, Trino/Spark sizing |
| Which fields are PII/restricted and what laws/policies apply?                    | Masking, RLS/CLS, retention, audit                 |
| Is Kubernetes production-approved for stateful services?                         | Deployment and operations model                    |
| Will Hive Metastore or Iceberg REST Catalog be the standard?                     | Catalog integration                                |
| Are Spark and Flink both required, or can one be standardized?                   | Operational complexity                             |
| Who owns each data product and DQ failure?                                       | Governance and support                             |
| Are JasperReports queries fixed and known?                                       | Aggregate design and performance optimization      |
| Is Superset truly optional or required for self-service analytics?               | Semantic layer and governance                      |
| Are source schema changes coordinated with the data platform?                    | Contracts and release process                      |


## 24. Final Output Format Recommendation

Use this document as the architecture review baseline. Before implementation, convert the target architecture into four controlled artifacts:


| Artifact                       | Purpose                                                                      |
| ------------------------------ | ---------------------------------------------------------------------------- |
| Architecture Decision Records  | Capture MinIO, Iceberg catalog, Spark/Flink, orchestrator, catalog decisions |
| Data Product Specification     | Define owners, SLAs, DQ rules, access, lineage, KPIs per domain              |
| Security and Governance Design | Define IAM, RLS/CLS, masking, audit, classification, retention               |
| Operational Runbook            | Define deployments, monitoring, incident response, DR, backfill procedures   |


## Recommended Immediate Next Steps

1. Decide the production catalog: Iceberg REST Catalog or Hive Metastore, not both as equal options.
2. Select orchestrator and define the first end-to-end DAG from Oracle CDC to one Gold mart.
3. Define data contracts for top source tables: `VU_AN`, `PHIEN_TOA`, `PHAN_QUYET`, `CANBO`, `DON_VI`.
4. Build idempotent CDC merge logic using primary key, SCN, operation type, and commit timestamp.
5. Add security baseline before broad access: SSO, TLS, service accounts, bucket policies, Trino roles, PII masking.
6. Add DQ gates and quarantine before publishing any Gold dataset.
7. Run a production-readiness test: Debezium outage, Kafka replay, MinIO node failure, bad schema change, Trino overload, and Iceberg rollback.

