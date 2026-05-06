# Prompt: Local Data Lakehouse Infrastructure Setup

You are a senior data platform engineer and lakehouse infrastructure architect.

Your task is to help me set up a local testing environment for a CDC-based data warehouse / lakehouse platform. This is infrastructure-only. Do not build business application code, dashboards, ETL business logic, or production deployment manifests unless explicitly requested.

## Context

I want to test this architecture locally:

```text
Oracle OLTP
  -> Debezium Oracle CDC
  -> Kafka
  -> Kafka Connect S3 Sink or equivalent raw writer
  -> MinIO object storage
  -> Spark with Apache Iceberg
  -> Hive Metastore or Iceberg REST Catalog
  -> Trino
  -> Optional Superset
  -> Optional Prometheus/Grafana
```

The goal is to prove that all infrastructure components can connect end-to-end:

```text
source database change
  -> CDC event in Kafka
  -> raw file in MinIO
  -> Iceberg table in warehouse storage
  -> queryable from Trino
  -> optionally visible from Superset
```

## Local Environment Assumptions

- Target environment: local machine.
- Preferred runtime: Docker Compose.
- This setup is for testing only, not production.
- Keep the setup simple, understandable, and debuggable.
- Use single-node services unless there is a strong reason not to.
- Use clear service names so containers can connect by Docker DNS name.
- Use persistent Docker volumes for important state.
- Avoid Kubernetes for the first version unless I explicitly ask for it.

## Required Components

Design and set up the following local infrastructure:

1. Source database
   - Preferred: Oracle Free / Oracle XE if feasible locally.
   - If Oracle setup is too heavy or blocked, propose PostgreSQL as a temporary CDC mock, but clearly explain the difference from Oracle CDC. (already have database server running)

2. Kafka
   - Use modern Kafka in KRaft mode if possible.
   - Expose broker access for internal Docker services and local host testing.

3. Kafka Connect
   - Install or include Debezium connector support.
   - Include the Debezium Oracle connector if Oracle is used.
   - Include S3 Sink connector support if using Kafka Connect to write raw files to MinIO.

4. MinIO
   - Use S3-compatible object storage.
   - Create buckets for:
     - `raw`
     - `validated`
     - `warehouse`
   - Make access keys available to Spark, Trino, Kafka Connect, and metadata/catalog services.

5. Metadata catalog
   - Use Hive Metastore backed by PostgreSQL, or Iceberg REST Catalog if simpler.
   - Choose one catalog approach for the local setup and explain why.

6. Spark
   - Configure Spark with Iceberg runtime support.
   - Configure Spark S3A access to MinIO.
   - Spark must be able to create and write Iceberg tables into the MinIO `warehouse` bucket.

7. Trino
   - Configure Trino Iceberg connector.
   - Trino must connect to the selected catalog.
   - Trino must read Iceberg table data from MinIO.

8. Optional Superset
   - Add only if it does not make the base setup too complex.
   - Superset should connect to Trino, not directly to MinIO.

9. Optional monitoring
   - Prometheus and Grafana can be added as optional services.
   - Keep monitoring minimal: service health, Kafka lag if practical, Trino health, MinIO health.

## Deliverables

Create a practical local infrastructure setup with:

1. A clear folder structure.
2. Docker Compose files or equivalent local infrastructure files.
3. Environment variable files or examples.
4. Configuration files for:
   - Kafka
   - Kafka Connect
   - Debezium connector
   - S3 Sink connector if used
   - MinIO
   - Hive Metastore or Iceberg REST Catalog
   - Spark
   - Trino Iceberg catalog
   - Superset if included
5. A README with step-by-step instructions:
   - Prerequisites
   - Startup order
   - How to verify each component
   - How to test end-to-end connectivity
   - How to stop and clean up
   - Common failure scenarios and fixes
6. A connection matrix showing:
   - source
   - destination
   - protocol
   - hostname
   - port
   - credentials source
7. A port map showing all local ports.
8. A short explanation of local-only limitations versus production requirements.

## Constraints

- Do not hide important complexity.
- Do not claim production readiness.
- Do not use insecure defaults without clearly labeling them as local-only.
- Do not hardcode real secrets.
- Do not require cloud services.
- Do not create business transformations yet.
- Do not create dimensional models yet.
- Do not create BI dashboards yet.
- Keep the first version focused on infrastructure connectivity.

## Expected End-to-End Test

The final local test should demonstrate:

1. Source database is running.
2. CDC connector can connect to the source database.
3. Kafka receives CDC events.
4. Kafka Connect or another raw writer writes CDC data into MinIO `raw`.
5. Spark can connect to MinIO and the catalog.
6. Spark can create a simple Iceberg test table in `warehouse`.
7. Trino can query that Iceberg table.
8. Superset, if included, can connect to Trino.

## Important Design Decisions To Explain

Before or during implementation, explain:

1. Whether Oracle or PostgreSQL is used as the local CDC source.
2. Whether raw files are written by Kafka S3 Sink, Flink, or Spark.
3. Whether Hive Metastore or Iceberg REST Catalog is used.
4. Whether Superset is included in the first version or deferred.
5. Which components are required for the minimal viable local stack.
6. Which components are optional and can be added later.

## Suggested Minimal First Version

If the full stack is too heavy, build in phases:

Phase 1:

```text
Kafka
Kafka Connect
MinIO
PostgreSQL metadata DB
Hive Metastore
Spark
Trino
```

Phase 2:

```text
Oracle Free/XE
Debezium Oracle connector
Kafka topic validation
Raw CDC write to MinIO
```

Phase 3:

```text
Superset
Prometheus
Grafana
OpenMetadata or DataHub
Great Expectations or Soda
```

## Reference Documentation

Use official documentation where possible:

- Docker Compose: https://docs.docker.com/compose/gettingstarted/
- Apache Kafka Quickstart: https://kafka.apache.org/quickstart
- Debezium Oracle Connector: https://debezium.io/documentation/reference/stable/connectors/oracle.html
- Confluent S3 Sink Connector: https://docs.confluent.io/kafka-connectors/s3-sink/current/overview.html
- Apache Iceberg Spark Getting Started: https://iceberg.apache.org/docs/latest/spark-getting-started/
- Apache Iceberg Spark Configuration: https://iceberg.apache.org/docs/latest/spark-configuration/
- Apache Hive Metastore Administration: https://hive.apache.org/docs/latest/admin/adminmanual-metastore-3-0-administration/
- Trino Iceberg Connector: https://trino.io/docs/current/connector/iceberg.html
- Apache Superset Docker Compose: https://superset.apache.org/admin-docs/installation/docker-compose
- Prometheus Getting Started: https://prometheus.io/docs/prometheus/latest/getting_started/
- Grafana Docker Installation: https://grafana.com/docs/grafana/latest/installation/docker/

## Response Style

Be practical and implementation-oriented.

When making choices, state:

- decision
- reason
- trade-off
- local testing impact
- production implication

If something is likely to fail locally, warn me before implementing it and propose a simpler path.

Start by giving me a concise setup plan, then proceed to create the infrastructure files.
