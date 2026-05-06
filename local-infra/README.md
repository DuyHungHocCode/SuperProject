# Local Lakehouse Infrastructure (Phase 1 + Phase 2)

Local-only Docker Compose stack that proves end-to-end connectivity for:

```
Oracle Free 23ai
   -> Debezium Oracle (Kafka Connect)
   -> Apache Kafka (KRaft)
   -> Confluent S3 Sink (Kafka Connect) -> MinIO/raw
                                        -> Spark + Iceberg -> MinIO/warehouse
                                                              + Iceberg REST catalog
                                                              -> Trino
```

> **Local testing only.** Single-node services, hardcoded weak credentials. Not for production.

---

## 1. Prerequisites

| Tool | Minimum | Notes |
|---|---|---|
| Docker Engine | 25+ | Linux native or Docker Desktop |
| Docker Compose | v2.20+ | Built into modern Docker |
| Free RAM | 12 GB | Oracle alone wants 4 GB; Spark image is 2 GB |
| Free disk | 15 GB | Images + data volumes |
| `curl`, `jq` | any | Used by scripts |
| Open ports | 1521, 8080, 8083, 8088, 8181, 8888, 9000, 9001, 10000, 19092 | Conflicts? Edit `docker-compose.yml` ports section |

> **Heads-up about your existing Oracle:** the local container exposes port `1521`. If your enterprise Oracle is also bound to host `1521`, change the `oracle` service's ports mapping to e.g. `"1522:1521"` and adjust your sqlplus host accordingly. The local stack itself does not need port 1521 published — services connect via Docker DNS (`oracle:1521`).

---

## 2. Folder layout

```
local-infra/
├── docker-compose.yml          # all services
├── .env.example                # copy to .env, edit if you like
├── README.md                   # this file
├── SETUP_REPORT.md             # detailed write-up of what was built
├── oracle/init/                # ARCHIVELOG + CDC user + sample table
├── kafka-connect/Dockerfile    # Debezium image + Confluent S3 Sink
├── connectors/*.json           # Debezium Oracle + S3 Sink configs
├── minio/init-buckets.sh       # creates raw, validated, warehouse
├── spark/conf/                 # spark-defaults.conf (Iceberg REST + S3A)
├── spark/jobs/                 # smoke test pyspark job
├── trino/etc/                  # Trino + Iceberg catalog properties
└── scripts/                    # start, stop, register, verify, e2e
```

---

## 3. Quick start

```bash
cd local-infra
cp .env.example .env

# Start in dependency order (builds the kafka-connect image on first run)
./scripts/start.sh

# Once everything is healthy, register the two connectors
./scripts/register-connectors.sh

# Per-component health check
./scripts/verify.sh

# Run the full Oracle -> Trino smoke test
./scripts/e2e-test.sh
```

First start takes 5–8 minutes — Oracle creates the seeded PDB, then bounces into ARCHIVELOG mode, then runs the CDC user / sample schema scripts.

---

## 4. Startup order (what `start.sh` does)

| Phase | Services | Why |
|---|---|---|
| A | `minio`, `kafka`, `oracle`, `minio-init` | storage + brokers + source DB |
| B | `iceberg-rest`, `kafka-connect` | catalog & connect framework need MinIO + Kafka |
| C | `spark`, `trino` | query engines need the catalog |

The script then waits up to 10 minutes for all healthchecks to flip green.

---

## 5. Verifying each component

| Component | Manual check |
|---|---|
| Oracle | `docker exec -it oracle sqlplus system/Oracle_Local_2026@//localhost:1521/FREE` then `SELECT log_mode FROM v$database;` → must return `ARCHIVELOG` |
| Kafka | `docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list` |
| Kafka Connect | `curl -s localhost:8083/connector-plugins | jq` (should list `OracleConnector`, `S3SinkConnector`) |
| MinIO | open http://localhost:9001 (login `minioadmin` / `minioadmin123`); buckets `raw`, `validated`, `warehouse` exist |
| Iceberg REST | `curl -s localhost:8181/v1/config | jq` |
| Spark | `docker exec -it spark spark-sql -e 'SHOW NAMESPACES IN lakehouse'` |
| Trino | `docker exec -it trino trino --execute 'SHOW CATALOGS'` (`iceberg` should appear) |

`scripts/verify.sh` automates all of the above.

---

## 6. End-to-end test (`scripts/e2e-test.sh`)

1. Inserts a row into `APPUSER.VU_AN` in Oracle.
2. Reads one record from Kafka topic `oracle.APPUSER.VU_AN`.
3. Lists files in MinIO `raw/` — at least one JSON file from the S3 Sink must appear within 3 minutes.
4. Submits the Spark job that creates Iceberg table `lakehouse.demo.smoke` in MinIO `warehouse/`.
5. Queries `iceberg.demo.smoke` from Trino.

A passing run means every connection in the architecture is real.

---

## 7. Stopping & cleaning up

```bash
./scripts/stop.sh           # stop containers, keep volumes (resume next time)
./scripts/stop.sh --wipe    # also delete oracle-data, kafka-data, minio-data
```

> Wiping volumes forces another full Oracle bootstrap on next start.

---

## 8. Port map (host)

| Port | Service | Purpose | Insecure? |
|---|---|---|---|
| 1521 | Oracle | SQL*Net listener | password in `.env` |
| 19092 | Kafka | EXTERNAL listener (host clients) | PLAINTEXT |
| 8083 | Kafka Connect | REST API | no auth |
| 9000 | MinIO | S3 API | minioadmin/minioadmin123 |
| 9001 | MinIO | Web console | same creds |
| 8181 | Iceberg REST | catalog API | no auth |
| 8888 | Spark | Jupyter (image default) | no auth |
| 8088 | Spark | Web UI | no auth |
| 10000 | Spark | Thrift server (unused) | no auth |
| 8080 | Trino | HTTP coordinator | no auth |

All listed credentials are local-test defaults; rotate before exposing anything beyond `localhost`.

---

## 9. Connection matrix

| From | To | Protocol | Hostname:Port (in-cluster) | Credentials source |
|---|---|---|---|---|
| Debezium (Connect) | Oracle | Oracle Net (TNS) | `oracle:1521` (service `FREE`, PDB `FREEPDB1`) | `connectors/debezium-oracle.json` |
| Debezium | Kafka | PLAINTEXT | `kafka:9092` | env on `kafka-connect` |
| S3 Sink (Connect) | Kafka | PLAINTEXT | `kafka:9092` | env on `kafka-connect` |
| S3 Sink | MinIO | S3 / HTTP | `minio:9000` | `AWS_ACCESS_KEY_ID/SECRET` env |
| Iceberg REST | MinIO | S3 / HTTP | `minio:9000` | `AWS_*` env on `iceberg-rest` |
| Spark | Iceberg REST | HTTP | `iceberg-rest:8181` | `spark-defaults.conf` |
| Spark | MinIO | S3A / HTTP | `minio:9000` | `spark-defaults.conf` |
| Trino | Iceberg REST | HTTP | `iceberg-rest:8181` | `trino/etc/catalog/iceberg.properties` |
| Trino | MinIO | S3 / HTTP | `minio:9000` | same |
| Host shell (you) | Kafka | PLAINTEXT | `localhost:19092` | none |
| Host shell | Trino | HTTP | `localhost:8080` | none |
| Host shell | Oracle | SQL*Net | `localhost:1521` | `ORACLE_PWD` in `.env` |

---

## 10. Common failure scenarios

| Symptom | Likely cause | Fix |
|---|---|---|
| `oracle` container restarting; logs say `ORA-00257: archiver error` | Archive destination filling up. | `./scripts/stop.sh --wipe` and restart, or increase `db_recovery_file_dest_size` via a custom init script. |
| Debezium connector status `FAILED` with `ORA-01031: insufficient privileges` | LogMiner grants didn't apply (e.g. `02-cdc-user.sql` ran on the wrong container). | `./scripts/stop.sh --wipe` to re-run init scripts cleanly. |
| `S3SinkConnector` `FAILED` with `Access Denied` to MinIO | Wrong `AWS_ACCESS_KEY_ID/SECRET_ACCESS_KEY` on `kafka-connect`. | Check `.env`, then `docker compose up -d kafka-connect`. |
| Kafka Connect plugins list missing `OracleConnector` | Image didn't build, or stale image cached. | `docker compose build --no-cache kafka-connect && docker compose up -d kafka-connect`. |
| Trino: `Catalog 'iceberg' not found` | Bad `iceberg.properties` or REST catalog not up. | `curl localhost:8181/v1/config`; check `trino/etc/catalog/iceberg.properties` mounted read-only. |
| Spark job fails: `S3 endpoint not reachable` | Wrong endpoint or scheme in `spark-defaults.conf`. | Must be `http://minio:9000` (no https, path-style). |
| Host port 1521 already in use | Your enterprise Oracle uses 1521. | Change compose mapping to `"1522:1521"`; in-cluster traffic still uses `oracle:1521`. |

For Debezium specifically, watch logs:
```bash
docker logs -f kafka-connect | grep -i -E 'oracle|logminer|error'
```

---

## 11. Local-only limitations vs production

| Topic | Local choice | Production requirement |
|---|---|---|
| Auth | Hardcoded passwords, no TLS, anonymous Trino | TLS everywhere, OAuth/OIDC for Trino, vault-managed secrets |
| HA | 1 Kafka broker, 1 Connect worker, 1 Trino coordinator | Multi-broker Kafka with replication-factor ≥ 3, Connect distributed cluster, Trino with separate workers |
| Catalog backend | Iceberg REST with default JDBC store | REST catalog backed by managed Postgres or Hive Metastore + HA Postgres |
| Storage | MinIO single node | Real S3 / managed object store, or distributed MinIO |
| CDC | Single Debezium task | Sized tasks per high-traffic table, schema registry, dead-letter queue |
| Schema | JSON, schemas disabled | Avro/Protobuf via Schema Registry; explicit contracts |
| Monitoring | Container healthchecks only | Prometheus, Grafana, alerting on lag and failed tasks |
| Backups | None | Iceberg snapshot retention policy + MinIO bucket replication |
| Network | Single Docker bridge | Private VPC, segmented subnets, no public endpoints |

---

## 12. Phase scope reminder

**Included (Phase 1 + 2):** Oracle, Debezium Oracle CDC, Kafka, Kafka Connect, S3 Sink, MinIO, Iceberg REST catalog, Spark + Iceberg, Trino.

**Deferred (Phase 3):** Superset, Prometheus, Grafana, OpenMetadata/DataHub, Great Expectations/Soda. Add only after the Phase 1+2 happy-path passes.
