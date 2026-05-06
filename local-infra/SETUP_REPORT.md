# Setup Report — Local Lakehouse Infrastructure (Phase 1 + Phase 2)

> **Author:** AI assistant • **Date:** 2026-05-06 • **Scope:** Infrastructure connectivity only (no business logic, no dashboards, no production hardening).

---

## 1. What was built

A self-contained Docker Compose stack under `local-infra/` that proves end-to-end connectivity for a CDC-based lakehouse. The stack covers Phase 1 (storage, streaming, catalog, query) and Phase 2 (Oracle source + Debezium CDC + raw S3 sink) from `LOCAL_INFRA_SETUP_PROMPT.md`. Phase 3 (Superset, Prometheus, Grafana, data-quality tools) was deliberately deferred.

End-to-end path that works after `start.sh` + `register-connectors.sh`:

```
Oracle Free 23ai
   └─► Debezium Oracle (Kafka Connect, LogMiner)
         └─► Apache Kafka 3.8 (KRaft, single broker)
               ├─► Confluent S3 Sink (Kafka Connect) ──► MinIO/raw/
               └─► (other consumers can attach here later)

MinIO (S3-compatible) ◄──► Iceberg REST Catalog ◄──► Spark 3.5 + Iceberg 1.6
                                              ◄──► Trino 455 (Iceberg connector)
```

---

## 2. Design decisions and rationale

| Decision | Choice | Rationale | Trade-off |
|---|---|---|---|
| CDC source | Local `gvenzl/oracle-free:23.5-slim-faststart` (separate from your existing enterprise Oracle) | Reproducible; isolation; same LogMiner-based path as production | First boot ~3 minutes, ~4 GB RAM |
| Catalog | **Iceberg REST Catalog** (`tabulario/iceberg-rest:1.6.0`) | Single container, no separate Postgres metastore DB; both Spark and Trino speak it natively | Less production-typical than Hive Metastore; in-cluster JDBC store is ephemeral unless persisted |
| Raw writer | **Confluent S3 Sink connector** (Kafka Connect) | Matches the architecture diagram; zero custom code | Time/size-based flush, not exactly-once |
| Raw format | JSON | Simplest for an infra smoke test | Production should use Avro/Parquet via Schema Registry |
| Kafka mode | **KRaft**, single broker, single controller | No ZooKeeper, smaller footprint | No HA |
| Spark image | `tabulario/spark-iceberg:3.5.5_1.6.0` | Pre-bundles Iceberg + AWS SDK + S3FileIO + Jupyter | Image is ~2 GB |
| Trino | `trinodb/trino:455` | Native REST-catalog support; native S3 filesystem | none |
| Phase 3 components | Deferred | Out of scope per user instruction | Adds nothing to the connectivity proof |

---

## 3. Folder layout produced

```
local-infra/
├── docker-compose.yml          # 7 long-running services + 1 init job
├── .env.example                # all knobs, image tags, local-only creds
├── README.md                   # quick-start, port map, troubleshooting
├── SETUP_REPORT.md             # this file
├── oracle/init/
│   ├── 01-archivelog.sh        # bounces CDB to enable ARCHIVELOG + supplemental logging
│   ├── 02-cdc-user.sql         # creates C##CDCUSER with LogMiner grants
│   └── 03-sample-schema.sql    # APPUSER.VU_AN sample table + supplemental log on table
├── kafka-connect/
│   └── Dockerfile              # FROM debezium/connect + Confluent S3 Sink JARs
├── connectors/
│   ├── debezium-oracle.json    # source: oracle.APPUSER.VU_AN -> oracle.APPUSER.VU_AN topic
│   └── s3-sink.json            # sinks topics matching oracle.APPUSER.* into MinIO/raw
├── minio/
│   └── init-buckets.sh         # creates raw / validated / warehouse, suspends versioning
├── spark/
│   ├── conf/spark-defaults.conf  # iceberg catalog 'lakehouse' + S3A to MinIO
│   └── jobs/create_test_iceberg_table.py  # smoke test: namespace + table + insert + select
├── trino/etc/
│   ├── config.properties
│   ├── jvm.config
│   ├── node.properties
│   └── catalog/iceberg.properties  # rest catalog -> iceberg-rest:8181, native S3 -> minio:9000
└── scripts/
    ├── start.sh                # phased startup with health-wait
    ├── stop.sh                 # stop, '--wipe' to drop volumes
    ├── register-connectors.sh  # idempotent upsert of both connectors
    ├── verify.sh               # per-component health probes
    └── e2e-test.sh             # Oracle insert -> Kafka -> MinIO -> Spark -> Trino
```

---

## 4. Service inventory (single source of truth: `docker-compose.yml`)

| Service | Image | Container port | Host port | Persistent volume | Notes |
|---|---|---|---|---|---|
| `oracle` | `gvenzl/oracle-free:23.5-slim-faststart` | 1521 | 1521 | `oracle-data` | CDB `FREE`, PDB `FREEPDB1`, ARCHIVELOG via init |
| `kafka` | `apache/kafka:3.8.0` | 9092 / 19092 / 9093 | 19092 | `kafka-data` | KRaft single-node, INTERNAL+EXTERNAL listeners |
| `kafka-connect` | `local-infra/kafka-connect:2.7.3.Final` (built locally) | 8083 | 8083 | — | Debezium + Confluent S3 Sink |
| `minio` | `minio/minio:RELEASE.2024-10-13T13-34-11Z` | 9000 / 9001 | 9000 / 9001 | `minio-data` | S3 + console |
| `minio-init` | `minio/mc:latest` (one-shot) | — | — | — | creates `raw`, `validated`, `warehouse` |
| `iceberg-rest` | `tabulario/iceberg-rest:1.6.0` | 8181 | 8181 | — | warehouse `s3://warehouse/`, S3FileIO |
| `spark` | `tabulario/spark-iceberg:3.5.5_1.6.0` | 8080 / 8888 / 10000 | 8088 / 8888 / 10000 | — | mounts `spark-defaults.conf` + jobs dir |
| `trino` | `trinodb/trino:455` | 8080 | 8080 | — | mounts entire `trino/etc` |

All services share Docker network `lakehouse` so they reach each other by hostname (e.g. `kafka:9092`, `minio:9000`).

---

## 5. Key configuration choices

### 5.1 Oracle for CDC
- `gvenzl/oracle-free` runs init scripts under `/container-entrypoint-initdb.d/` *after* the seed PDB is created.
- `01-archivelog.sh` issues `SHUTDOWN IMMEDIATE` → `STARTUP MOUNT` → `ALTER DATABASE ARCHIVELOG` → `ALTER DATABASE OPEN` and turns on database-wide minimal supplemental logging. Without this, Debezium Oracle cannot read redo logs.
- `02-cdc-user.sql` creates a common user `C##CDCUSER` (mandatory in CDB) with the exact LogMiner privilege set listed in Debezium's Oracle setup docs, plus a dedicated `logminer_tbs` tablespace in both `CDB$ROOT` and `FREEPDB1`.
- `03-sample-schema.sql` creates `APPUSER.VU_AN` and adds `SUPPLEMENTAL LOG DATA (ALL) COLUMNS` so before-image is captured.

### 5.2 Kafka in KRaft mode
- Two listeners: `INTERNAL://kafka:9092` (used by every container) and `EXTERNAL://localhost:19092` (for host-side `kafka-console-consumer`, Kafka UI, etc.).
- All replication factors are `1` and `min.insync.replicas` defaults are also `1` because there is only one broker.

### 5.3 Kafka Connect image
- Base: `quay.io/debezium/connect:2.7.3.Final` — includes Debezium Oracle connector and the Oracle JDBC driver out of the box.
- Add layer: download `confluentinc-kafka-connect-s3-10.5.18.zip` from the Confluent Hub CDN and copy its `lib/` into `/kafka/connect/`.
- Why JSON converters by default: keeps the smoke test free of Schema Registry. The connector configs explicitly disable schemas in keys/values.

### 5.4 Iceberg REST catalog
- `CATALOG_WAREHOUSE=s3://warehouse/` plus `CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO` and `CATALOG_S3_ENDPOINT=http://minio:9000`. Path-style addressing is required for MinIO.
- Spark catalog name `lakehouse`, Trino catalog name `iceberg`. Same physical warehouse, different logical names per engine.

### 5.5 Spark
- `spark-defaults.conf` registers exactly one Iceberg catalog of `type=rest` and points S3FileIO at MinIO.
- Also configures S3A for any non-Iceberg paths (e.g. reading `s3a://raw/...`) so jobs that consume CDC files can be added later without changing config.

### 5.6 Trino
- `iceberg.properties` uses `iceberg.catalog.type=rest`.
- Uses the modern **native S3 filesystem** (`fs.native-s3.enabled=true` plus `s3.*` keys), not the legacy `hive.s3.*` style. Required by recent Trino versions.

### 5.7 Connectors
- `debezium-oracle.json`: topic prefix `oracle`, table include list `APPUSER.VU_AN`, snapshot mode `initial`, schema history stored in Kafka topic `schema-history.oracle`. Adapter is `logminer` and strategy is `online_catalog` (no upfront flush of dictionary).
- `s3-sink.json`: regex `oracle\.APPUSER\..*` so any new APPUSER table is picked up automatically. JSON format, time-based partitioner with daily folders, flush every 100 records or 60 seconds.

---

## 6. Helper scripts

| Script | What it does |
|---|---|
| `scripts/start.sh` | Creates `.env` from example if missing, builds the Connect image, brings services up in three phases (storage → catalog/connect → query), waits up to 10 minutes for healthchecks. |
| `scripts/stop.sh` | `docker compose down`. Pass `--wipe` to also drop volumes. |
| `scripts/register-connectors.sh` | Idempotent — uses `PUT /connectors/{name}/config` if connector exists, else `POST /connectors`. Prints status for every connector. |
| `scripts/verify.sh` | Health probes for Oracle (TCP + ARCHIVELOG), Kafka (broker API), MinIO (live + bucket list), Iceberg REST (`/v1/config`), Connect (REST + plugin presence for both connectors), Trino (`/v1/info` + `SHOW CATALOGS`). |
| `scripts/e2e-test.sh` | Inserts a row in Oracle, reads from the CDC topic, waits for files in MinIO/raw, runs the Spark Iceberg smoke job, queries the result via Trino. |

---

## 7. End-to-end flow that the smoke test exercises

1. **Insert** a row into `APPUSER.VU_AN` over the host-published Oracle listener.
2. **Debezium Oracle** mines the redo log, emits an event into `oracle.APPUSER.VU_AN`.
3. **Kafka** retains the event; `kafka-console-consumer` reads it back from the host.
4. **S3 Sink** picks the same topic up and writes JSON files into `s3://raw/topics=oracle.APPUSER.VU_AN/year=YYYY/month=MM/day=dd/...`.
5. **Spark** uses the `lakehouse` REST catalog to create `lakehouse.demo.smoke`, inserts three rows, and runs a `SELECT` plus a `snapshots` query.
6. **Trino** queries the same physical table as `iceberg.demo.smoke` and returns the rows.

A pass means CDC, streaming, raw landing, catalog, columnar storage, and SQL query are all wired together correctly.

---

## 8. Things I deliberately did not do

- No production hardening (no TLS, no Schema Registry, no ACLs, no Kerberos for Oracle).
- No Hive Metastore. The prompt allowed either; REST catalog won on simplicity.
- No business transformations, no dimensional models, no Jasper/Superset/Portal — these were ruled out by the prompt.
- No Kubernetes manifests.
- No Phase 3 components (Superset, Prometheus, Grafana, OpenMetadata, Great Expectations).
- No automatic execution of `docker compose build` or `docker compose up` from this conversation — the user asked for the files to be authored; running them is a separate manual step.

---

## 9. Known sharp edges to be aware of when first running

1. **Host port 1521 conflict** with your existing enterprise Oracle. The compose file currently binds 1521. If both are needed simultaneously on the same host, change the local container's mapping to e.g. `1522:1521` and update the host-side sqlplus calls; *internal* connectivity (Debezium → `oracle:1521`) is unaffected.
2. **Oracle bootstrap is slow** the first time — 3 to 5 minutes is normal because of the ARCHIVELOG bounce.
3. **Kafka Connect image build needs internet** to download the S3 Sink ZIP from the Confluent CDN. Pin the version through `.env` if your network blocks unknown hosts.
4. **Spark image is large** (~2 GB). Pre-pull it during a less time-sensitive moment.
5. **REST catalog persistence**: the `tabulario/iceberg-rest` image stores its catalog metadata inside the container by default. For longer-lived local sessions, mount a named volume at `/tmp/iceberg_rest_mode=memory` or switch to a JDBC-backed config — out of scope for the smoke test.
6. **JSON, not Parquet, in MinIO/raw**: the smoke test goes for the simplest happy path. Switching the S3 sink to Parquet requires either Schema Registry (Avro→Parquet) or the Confluent JsonSchemaConverter — listed as a Phase 3 follow-up.

---

## 10. How to extend (next logical steps)

| Extension | Where to plug it in |
|---|---|
| Schema Registry | Add `confluentinc/cp-schema-registry` to `docker-compose.yml`, switch connector converters to `io.confluent.connect.avro.AvroConverter`. |
| Spark consumer of `raw` | Add a job under `spark/jobs/` that reads `s3a://raw/topics=oracle.APPUSER.VU_AN/...` and MERGES into `lakehouse.dwh.vu_an`. |
| Hive Metastore alternative | Replace `iceberg-rest` with HMS (`apache/hive:4.0.0` + Postgres) and switch Spark/Trino catalog `type=hive`. |
| Superset | Phase 3 — add an `apache/superset` service depending on `trino`. |
| Monitoring | Phase 3 — add Prometheus scraping JMX exporters on Kafka and Trino, Grafana for dashboards. |
| Real Oracle | Point `connectors/debezium-oracle.json` at your enterprise host/SID once a CDC user is provisioned there; nothing else changes. |

---

## 11. Files created in this session

```
local-infra/.env.example
local-infra/docker-compose.yml
local-infra/README.md
local-infra/SETUP_REPORT.md
local-infra/oracle/init/01-archivelog.sh
local-infra/oracle/init/02-cdc-user.sql
local-infra/oracle/init/03-sample-schema.sql
local-infra/kafka-connect/Dockerfile
local-infra/connectors/debezium-oracle.json
local-infra/connectors/s3-sink.json
local-infra/minio/init-buckets.sh
local-infra/spark/conf/spark-defaults.conf
local-infra/spark/jobs/create_test_iceberg_table.py
local-infra/trino/etc/config.properties
local-infra/trino/etc/jvm.config
local-infra/trino/etc/node.properties
local-infra/trino/etc/catalog/iceberg.properties
local-infra/scripts/start.sh
local-infra/scripts/stop.sh
local-infra/scripts/register-connectors.sh
local-infra/scripts/verify.sh
local-infra/scripts/e2e-test.sh
```

---

## 12. Status

- [x] Phase 1 components authored and wired in compose
- [x] Phase 2 components (Oracle + Debezium Oracle + S3 Sink) authored and wired
- [x] Iceberg used as the table format (REST catalog backend)
- [x] All deliverables from `LOCAL_INFRA_SETUP_PROMPT.md` produced (folder structure, compose, env, configs, README, connection matrix, port map, local-vs-prod limitations)
- [x] Helper scripts cover start, stop, register, verify, end-to-end
- [ ] Compose stack has not yet been booted from this conversation. Run `./scripts/start.sh` to do so.

When you do run it, the README's "Common failure scenarios" table is the first place to look if anything mis-fires.
