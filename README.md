# Data Lakehouse V2 — End-to-End Data Engineering Platform

[![Python](https://img.shields.io/badge/Python-3.10+-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![.NET](https://img.shields.io/badge/.NET_8-512BD4?logo=dotnet&logoColor=white)](https://dotnet.microsoft.com/)
[![C#](https://img.shields.io/badge/C%23-239120?logo=csharp&logoColor=white)](https://learn.microsoft.com/en-us/dotnet/csharp/)
[![HTML5](https://img.shields.io/badge/HTML5-E34F26?logo=html5&logoColor=white)](https://developer.mozilla.org/en-US/docs/Web/HTML)
[![CSS3](https://img.shields.io/badge/CSS3-1572B6?logo=css3&logoColor=white)](https://developer.mozilla.org/en-US/docs/Web/CSS)
[![JavaScript](https://img.shields.io/badge/JavaScript-F7DF1E?logo=javascript&logoColor=black)](https://developer.mozilla.org/en-US/docs/Web/JavaScript)
[![Airflow](https://img.shields.io/badge/Airflow-2.7.3-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![Spark](https://img.shields.io/badge/Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Kafka](https://img.shields.io/badge/Kafka-7.5.0-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Debezium](https://img.shields.io/badge/Debezium-2.5-FF4F4B?logo=apachekafka&logoColor=white)](https://debezium.io/)
[![Iceberg](https://img.shields.io/badge/Apache_Iceberg-REST_Catalog-4A90D9?logo=apache&logoColor=white)](https://iceberg.apache.org/)
[![Trino](https://img.shields.io/badge/Trino-435-DD00A1?logo=trino&logoColor=white)](https://trino.io/)
[![dbt](https://img.shields.io/badge/dbt-1.7.2-FF694B?logo=dbt&logoColor=white)](https://www.getdbt.com/)
[![Flink](https://img.shields.io/badge/Apache_Flink-1.18-E6526F?logo=apacheflink&logoColor=white)](https://flink.apache.org/)
[![Marquez](https://img.shields.io/badge/Marquez-0.46.0-0D6EFD?logo=openlineage&logoColor=white)](https://marquezproject.ai/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-336791?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![MySQL](https://img.shields.io/badge/MySQL-8.0-4479A1?logo=mysql&logoColor=white)](https://www.mysql.com/)
[![MongoDB](https://img.shields.io/badge/MongoDB-6.0-47A248?logo=mongodb&logoColor=white)](https://www.mongodb.com/)
[![Redis](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)](https://redis.io/)
[![MinIO](https://img.shields.io/badge/MinIO-C72E49?logo=minio&logoColor=white)](https://min.io/)
[![MLflow](https://img.shields.io/badge/MLflow-2.9.2-0194E2?logo=mlflow&logoColor=white)](https://mlflow.org/)
[![Prometheus](https://img.shields.io/badge/Prometheus-2.48-E6522C?logo=prometheus&logoColor=white)](https://prometheus.io/)
[![Grafana](https://img.shields.io/badge/Grafana-10.2-F46800?logo=grafana&logoColor=white)](https://grafana.com/)
[![Swagger](https://img.shields.io/badge/Swagger-85EA2D?logo=swagger&logoColor=black)](https://swagger.io/)
[![Serilog](https://img.shields.io/badge/Serilog-2B2D42?logo=dotnet&logoColor=white)](https://serilog.net/)
[![Dapper](https://img.shields.io/badge/Dapper_ORM-512BD4?logo=nuget&logoColor=white)](https://github.com/DapperLib/Dapper)
[![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)
[![Kubernetes](https://img.shields.io/badge/Kubernetes-326CE5?logo=kubernetes&logoColor=white)](https://kubernetes.io/)
[![Terraform](https://img.shields.io/badge/Terraform-7B42BC?logo=terraform&logoColor=white)](https://www.terraform.io/)
[![GitHub Actions](https://img.shields.io/badge/GitHub_Actions-2088FF?logo=githubactions&logoColor=white)](https://github.com/features/actions)
[![Helm](https://img.shields.io/badge/Helm-0F1689?logo=helm&logoColor=white)](https://helm.sh/)
[![Argo CD](https://img.shields.io/badge/Argo_CD-EF7B4D?logo=argo&logoColor=white)](https://argoproj.github.io/cd/)

A **production-grade Data Lakehouse** following the **Medallion Architecture (Bronze / Silver / Gold)** with CDC ingestion via Debezium, Apache Iceberg as the open table format on MinIO, dbt for SQL-as-code transformations, Trino for federated MPP queries, OpenLineage/Marquez for data lineage, and Apache Flink for stateful stream processing — all orchestrated through **30 Docker services** managed by a single `docker compose` stack.

## Table of Contents

- [Architecture](#architecture)
- [Pipeline Flows](#pipeline-flows)
- [Medallion Layers](#medallion-layers)
- [Technology Stack](#technology-stack)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Service URLs](#service-urls)
- [API Documentation (.NET 8 Backend)](#api-documentation-net-8-backend)
- [Airflow DAGs](#airflow-dags)
- [Lakehouse V2 Features](#lakehouse-v2-features)
- [Testing](#testing)
- [CI/CD Pipeline](#cicd-pipeline)
- [Project Structure](#project-structure)
- [Configuration](#configuration)
- [Contributing](#contributing)
- [License](#license)

## Architecture

```mermaid
graph TB
    subgraph Sources
        MYSQL[(MySQL 8.0<br/>Source DB)]
        KP[Kafka Producer<br/>Sensor Data]
    end

    subgraph CDC_Ingestion
        DEB[Debezium 2.5<br/>Binlog CDC Connector]
    end

    subgraph Streaming
        ZK[Zookeeper] --> KAFKA[Kafka 7.5.0]
        KP --> KAFKA
        DEB --> KAFKA
    end

    subgraph Processing
        SPB[Spark Structured Streaming<br/>foreachBatch → Iceberg Bronze]
        FLINK[Apache Flink 1.18<br/>Stateful Streaming<br/>Phase 3]
    end

    subgraph Lakehouse_Medallion["Medallion Lakehouse (Iceberg on MinIO)"]
        BRONZE[🥉 Bronze Layer<br/>Append-only CDC<br/>All operations preserved]
        SILVER[🥈 Silver Layer<br/>Deduped + Latest State<br/>Deletes removed]
        GOLD[🥇 Gold Layer<br/>Business Metrics<br/>fact_orders, agg_daily_revenue]
    end

    subgraph Transformation
        DBT[dbt 1.7.2<br/>Bronze views → Silver incremental<br/>Silver → Gold tables]
        AIR[Airflow 2.7.3<br/>dbt Orchestration DAG<br/>@hourly]
    end

    subgraph Query_Federation
        TRINO[Trino 435<br/>MPP Federation Engine]
        ICEREST[Iceberg REST Catalog<br/>:8181]
    end

    subgraph Lineage
        MARQ[Marquez UI<br/>OpenLineage<br/>:3000]
    end

    subgraph Serving
        API[.NET 8 API<br/>Swagger :5000]
        MLFLOW[MLflow 2.9.2<br/>:5001]
        MINIO[MinIO<br/>S3-Compatible Storage]
    end

    subgraph Observability
        PROM[Prometheus :9090] --> GRAF[Grafana :3001]
    end

    MYSQL --> DEB
    KAFKA --> SPB
    KAFKA --> FLINK
    SPB --> BRONZE
    FLINK --> BRONZE
    BRONZE --> SILVER
    SILVER --> GOLD
    AIR --> DBT
    DBT --> SILVER
    DBT --> GOLD
    GOLD --> TRINO
    TRINO --> ICEREST
    ICEREST --> MINIO
    TRINO --> API
    TRINO --> MLFLOW
    DBT --> MARQ
    PROM --> AIR
    PROM --> SPB
```

## Pipeline Flows

### CDC Ingestion Pipeline (Real-time)

```
MySQL binlog → Debezium (binlog capture) → Kafka topics (cdc.source_db.orders, cdc.source_db.customers)
  → Spark Structured Streaming (foreachBatch, 30s trigger)
  → Bronze Layer (Iceberg on MinIO) — append-only, all CDC ops preserved
```

### Medallion Transformation (Hourly via Airflow dbt DAG)

```
Bronze (Iceberg) → dbt incremental models (merge strategy, dedup by order_id)
  → Silver Layer — latest state, deletes removed, schema tested
  → dbt table models (business logic JOINs)
  → Gold Layer — fact_orders, agg_daily_revenue
```

### Federation Query (Trino)

```
Trino → Iceberg REST Catalog → Iceberg tables (Bronze/Silver/Gold)
       → PostgreSQL connector (cross-source federation)
  → BI Dashboards / .NET 8 API / MLflow
```

### Stateful Flink Streaming (Phase 3)

```
Kafka (sensor_readings) → Flink (WatermarkStrategy, TumblingEventTimeWindows 1min)
  → KeyBy device_id → Aggregate count/avg/max per window
  → Iceberg Bronze (sensor_aggregations)
```

## Medallion Layers

| Layer | Table | Materialization | Description |
|-------|-------|-----------------|-------------|
| **Bronze** | `lakehouse.bronze.orders` | Iceberg — append-only | All CDC operations preserved, `__op` field included |
| **Bronze** | `lakehouse.bronze.customers` | Iceberg — append-only | Raw customer CDC events |
| **Silver** | `lakehouse.silver.orders_silver` | Iceberg — incremental merge | Deduped, latest state, deletes filtered out |
| **Silver** | `lakehouse.silver.customers_silver` | Iceberg — incremental merge | Latest customer state |
| **Gold** | `lakehouse.gold.fact_orders` | Iceberg — table | JOIN orders + customers + date spine |
| **Gold** | `lakehouse.gold.agg_daily_revenue` | Iceberg — table | Daily totals, avg order value |

## Technology Stack

| Layer | Technology | Version | Purpose |
|-------|-----------|---------|---------|
| **Orchestration** | Apache Airflow | 2.7.3 | DAG scheduling — dbt runs, CDC monitoring |
| **Batch Processing** | Apache Spark | 3.5.3 | Structured Streaming → Iceberg Bronze |
| **Stream Processing** | Apache Kafka | 7.5.0 (Confluent) | Event streaming, CDC topic bus |
| **CDC Ingestion** | Debezium | 2.5 | MySQL binlog capture → Kafka |
| **Open Table Format** | Apache Iceberg | REST Catalog | Medallion layers (Bronze/Silver/Gold) on MinIO |
| **Transformation** | dbt | 1.7.2 (Trino adapter) | SQL-as-code, incremental models, schema tests |
| **Query Engine** | Trino | 435 | MPP federation — Iceberg + PostgreSQL in one SQL |
| **Stateful Streaming** | Apache Flink | 1.18 | Windowed aggregations, watermarks (Phase 3) |
| **Data Lineage** | OpenLineage / Marquez | 0.46.0 | End-to-end lineage graph (Phase 2) |
| **Object Storage** | MinIO | latest | S3-compatible lakehouse storage |
| **Source Database** | MySQL | 8.0 | Transactional source system |
| **Analytics DB** | PostgreSQL | 15 | Trino federation partner, MLflow backend |
| **Cache** | Redis | 7-alpine | Caching and session storage |
| **Document Store** | MongoDB | 6.0.13 | NoSQL storage for semi-structured data |
| **REST API** | .NET 8 | 8.0 | Backend API with Swagger documentation |
| **ML Tracking** | MLflow | 2.9.2 | Experiment tracking and model registry |
| **Metrics** | Prometheus | 2.48.1 | Metrics collection and alerting |
| **Dashboards** | Grafana | 10.2.3 | Visualization and monitoring dashboards |
| **IaC** | Terraform + Kubernetes | -- | Cloud deployment manifests |

## Prerequisites

- **Docker** and **Docker Compose** v2+
- **Python 3.10+** (for running tests locally)
- **Make** (GNU Make)
- **24 GB RAM** recommended for full V2 stack (or **16 GB** with Phase 1 only)
- Ports available: `2181, 3000, 3001, 3306, 5000, 5001, 5432, 6379, 7077, 8080, 8081, 8082, 8083, 8084, 8085, 8086, 8090, 8181, 9000, 9001, 9090, 9092, 9200, 27017`

## Quick Start

```bash
# 1. Clone the repository
git clone https://github.com/naomitruong/E2E-Data-Pipeline-Cloud.git
cd E2E-Data-Pipeline-Cloud

# 2. Create environment file
cp .env.example .env

# 3. Build and start all 30 services
make build
make up

# 4. Verify services are running
make health
make urls

# 5. Register Debezium CDC connector
bash scripts/register_debezium.sh

# 6. Verify CDC is working (insert → Kafka → Iceberg Bronze within 30s)
docker exec mysql mysql -u pipeline_user -ppipeline_secret_2024 source_db \
  -e "INSERT INTO orders (customer_id, amount) VALUES (1, 123.45);"

# 7. Run dbt transformations (Bronze → Silver → Gold)
docker exec dbt dbt run --project-dir /dbt
docker exec dbt dbt test --project-dir /dbt

# 8. Query via Trino
docker exec -it trino trino
> USE iceberg.gold;
> SELECT * FROM fact_orders ORDER BY order_id DESC LIMIT 10;
```

### Key Make Commands

| Command | Description |
|---------|-------------|
| `make up` | Start all 30 services |
| `make up-lite` | Start core services only (~8GB RAM) |
| `make down` | Stop all services |
| `make build` | Build all Docker images |
| `make rebuild` | Full rebuild from scratch (no cache) |
| `make test` | Run Python tests |
| `make lint` | Lint Python code with flake8 |
| `make health` | Show health status of all containers |
| `make status` | Show running container status |
| `make urls` | Print all service URLs |
| `make spark-batch` | Submit Spark batch ETL job |
| `make spark-stream` | Submit Spark CDC → Iceberg streaming job |
| `make trigger-batch` | Trigger `batch_ingestion_dag` in Airflow |
| `make trigger-dbt` | Trigger `dbt_orchestration_dag` in Airflow |
| `make list-dags` | List all Airflow DAGs |
| `make kafka-topics` | List Kafka topics (including CDC topics) |
| `make clean` | Stop services and remove all volumes |
| `make deploy-k8s` | Deploy to any Kubernetes cluster via Helm |
| `make deploy-aws` | Deploy to AWS EKS (Terraform + Helm) |
| `make deploy-gcp` | Deploy to GCP GKE via Helm |
| `make deploy-azure` | Deploy to Azure AKS via Helm |
| `make deploy-onprem` | Deploy to on-prem K8s (k3s, kubeadm) |
| `make deploy-teardown` | Remove deployment from any target |

## Deployment

The pipeline deploys to **any environment** using a single command:

```mermaid
graph LR
    subgraph "Local / On-Prem"
        DC[Docker Compose<br/>make deploy-local]
        DL[Docker Compose Lite<br/>make deploy-lite]
        OP[On-Prem K8s<br/>make deploy-onprem]
    end
    subgraph "Cloud Providers"
        AWS[AWS EKS<br/>make deploy-aws]
        GCP[GCP GKE<br/>make deploy-gcp]
        AZ[Azure AKS<br/>make deploy-azure]
    end
    subgraph "Any Kubernetes"
        K8S[Helm Chart<br/>make deploy-k8s]
    end

    DC --> |30 services| Pipeline
    DL --> |Phase 1 only| Pipeline
    OP --> |Helm| Pipeline
    AWS --> |Terraform + Helm| Pipeline
    GCP --> |Helm| Pipeline
    AZ --> |Helm| Pipeline
    K8S --> |Helm| Pipeline
```

| Target | Command | Requirements | Resources |
|--------|---------|-------------|-----------|
| **Local (full V2)** | `make deploy-local` | Docker | 24GB RAM |
| **Local (Phase 1)** | `make deploy-lite` | Docker | 16GB RAM |
| **Any K8s** | `make deploy-k8s` | kubectl, Helm | K8s cluster |
| **AWS** | `make deploy-aws` | Terraform, AWS CLI | EKS cluster |
| **GCP** | `make deploy-gcp` | gcloud, Helm | GKE cluster |
| **Azure** | `make deploy-azure` | az CLI, Helm | AKS cluster |
| **On-prem** | `make deploy-onprem` | kubectl, Helm | k3s / kubeadm / Rancher |

## Service URLs

| Service | URL | Credentials |
|---------|-----|-------------|
| **Airflow UI** | [http://localhost:8090](http://localhost:8090) | `admin` / `airflow_admin_2024` |
| **Trino UI** | [http://localhost:8080](http://localhost:8080) | -- |
| **AKHQ (Kafka)** | [http://localhost:8084](http://localhost:8084) | -- |
| **Debezium REST** | [http://localhost:8083](http://localhost:8083) | -- |
| **Marquez UI** | [http://localhost:3000](http://localhost:3000) | -- |
| **Flink UI** *(Phase 3)* | [http://localhost:8082](http://localhost:8082) | -- |
| **MinIO Console** | [http://localhost:9001](http://localhost:9001) | `minio` / `minio_secret_2024` |
| **Grafana** | [http://localhost:3001](http://localhost:3001) | `admin` / `admin_secret_2024` |
| **MLflow UI** | [http://localhost:5001](http://localhost:5001) | -- |
| **Spark Master UI** | [http://localhost:8081](http://localhost:8081) | -- |
| **Swagger (.NET API)** | [http://localhost:5000/swagger](http://localhost:5000/swagger) | -- |
| **Iceberg REST Catalog** | [http://localhost:8181](http://localhost:8181) | -- |
| **dbt Docs** *(manual)* | [http://localhost:8085](http://localhost:8085) | -- |
| **Prometheus** | [http://localhost:9090](http://localhost:9090) | -- |
| **PostgreSQL** | `localhost:5432` | `pipeline_user` / `pipeline_secret_2024` |
| **MySQL** | `localhost:3306` | `pipeline_user` / `pipeline_secret_2024` |
| **MongoDB** | `localhost:27017` | -- |
| **Redis** | `localhost:6379` | -- |

## API Documentation (.NET 8 Backend)

The .NET 8 API runs on port **5000** with interactive Swagger documentation at [`/swagger`](http://localhost:5000/swagger). Built with ASP.NET Core, Serilog structured logging, Polly retry policies, and Dapper micro-ORM.

```mermaid
graph LR
    C[Client] --> MW[Middleware<br/>X-Request-ID + Serilog]
    MW --> BC[BatchController]
    MW --> SC[StreamingController]
    MW --> WC[WarehouseController]
    MW --> MC[MLController]
    MW --> GC[GovernanceController]
    MW --> CC[CIController]
    MW --> HC[MonitoringController]
    BC --> MySQL & MinIO & Airflow
    SC --> Kafka & Airflow
    WC --> Trino & PostgreSQL
    MC --> MLflow
    GC --> Marquez
    CC --> GitHub
```

### Endpoints (16 routes)

| Method | Endpoint | Controller | Description |
|--------|----------|------------|-------------|
| `POST` | `/api/batch/ingest` | BatchController | Extract MySQL → validate → upload MinIO → trigger Airflow |
| `POST` | `/api/stream/produce` | StreamingController | Produce message to Kafka topic |
| `POST` | `/api/stream/run` | StreamingController | Trigger streaming monitoring DAG |
| `POST` | `/api/warehouse/transform` | WarehouseController | Trigger dbt orchestration DAG via Trino |
| `GET` | `/api/warehouse/health` | WarehouseController | Check Trino + Iceberg connectivity |
| `GET` | `/api/warehouse/trino/status` | WarehouseController | Trino config status + catalog info |
| `GET` | `/api/warehouse/aggregations/daily-orders` | WarehouseController | Daily order aggregations from Gold layer |
| `GET` | `/api/warehouse/pipeline-runs` | WarehouseController | Pipeline run history |
| `POST` | `/api/governance/lineage` | GovernanceController | Register data lineage in Marquez |
| `POST` | `/api/ml/run` | MLController | Create MLflow experiment run |
| `POST` | `/api/ci/trigger` | CIController | Dispatch GitHub Actions workflow |
| `GET` | `/api/monitor/health` | MonitoringController | Aggregated health of all services |
| `GET` | `/health` | Built-in | Full health check (6 dependency checks) |
| `GET` | `/health/ready` | Built-in | Readiness probe (critical deps only) |
| `GET` | `/health/live` | Built-in | Liveness probe (always 200) |
| `GET` | `/swagger` | Swashbuckle | Interactive API documentation |

## Airflow DAGs

| DAG | Schedule | Description |
|-----|----------|-------------|
| `batch_ingestion_dag` | Daily | Extract from MySQL, validate data quality, upload raw to MinIO, Spark transform, load to PostgreSQL |
| `streaming_monitoring_dag` | Every 15 min | Monitor Kafka broker health, check CDC consumer lag, alert on anomalies |
| `streaming_watchdog_dag` | Every 5 min | Check Spark Structured Streaming jobs (CDC → Iceberg Bronze) are alive; re-submit via `docker exec` if dead |
| `kafka_to_bronze_batch_dag` | Every 10 min | Scheduled Spark batch runs: read all available Kafka CDC messages once, append to Iceberg Bronze, then exit |
| `dbt_orchestration_dag` | Hourly | `dbt_debug → dbt_run_bronze → dbt_run_silver → dbt_test_silver → dbt_run_gold → dbt_test_gold → dbt_generate_docs` |
| `warehouse_transform_dag` | *(deprecated)* | Legacy Snowflake ETL — kept for reference, superseded by dbt DAG |

## Lakehouse V2 Features

### Iceberg Time Travel

```sql
-- Query data at a specific point in time
SELECT * FROM iceberg.bronze.orders
FOR TIMESTAMP AS OF TIMESTAMP '2024-01-15 12:00:00';

-- Browse snapshot history
SELECT * FROM iceberg."bronze"."orders$snapshots"
ORDER BY committed_at DESC;
```

### Schema Evolution (zero-downtime, no file rewrite)

```sql
ALTER TABLE iceberg.bronze.orders ADD COLUMN discount DECIMAL(5,2);
-- Old rows return NULL for discount — no file rewrite, no downtime
SELECT order_id, amount, discount FROM iceberg.bronze.orders LIMIT 5;
```

### Partition Evolution

```sql
ALTER TABLE iceberg.silver.orders_silver
ADD PARTITION FIELD months(order_date);
-- Old daily-partitioned data coexists with new monthly partitions
```

### Trino Federation Query (Iceberg + PostgreSQL in one SQL)

```sql
SELECT
    i.order_id,
    i.amount         AS lakehouse_amount,
    p.amount         AS postgres_amount,
    i.amount - p.amount AS discrepancy
FROM iceberg.gold.fact_orders i
JOIN postgresql.public.orders_transformed p ON i.order_id = p.order_id
WHERE ABS(i.amount - p.amount) > 0.01;
```

### dbt Tests (Silver layer data quality)

```yaml
# silver/schema.yml
models:
  - name: orders_silver
    columns:
      - name: order_id
        tests: [unique, not_null]
      - name: amount
        tests:
          - dbt_utils.expression_is_true:
              expression: "> 0"
      - name: customer_id
        tests:
          - relationships:
              to: ref('customers_silver')
              field: customer_id
```

### End-to-End Demo (CDC to Gold in ~60 seconds)

```bash
# 1. Insert into MySQL source
docker exec mysql mysql -u pipeline_user -ppipeline_secret_2024 source_db \
  -e "INSERT INTO orders (customer_id, amount) VALUES (1, 999.99);"

# 2. Confirm CDC message in Kafka (AKHQ: http://localhost:8084)
#    Topic: cdc.source_db.orders — new message appears within seconds

# 3. Wait 30s for Spark Structured Streaming to write to Bronze
docker exec -it trino trino --execute \
  "SELECT * FROM iceberg.bronze.orders ORDER BY _ingested_at DESC LIMIT 1;"

# 4. Trigger dbt orchestration → Silver → Gold
# (Or wait for @hourly Airflow trigger)
docker exec dbt dbt run --project-dir /dbt
docker exec dbt dbt test --project-dir /dbt

# 5. Query Gold layer
docker exec -it trino trino --execute \
  "SELECT * FROM iceberg.gold.fact_orders ORDER BY order_id DESC LIMIT 1;"
```

## Testing

```bash
make test
```

| Test File | Scope |
|-----------|-------|
| `tests/test_pipeline_config.py` | Environment variables, connection strings, service configuration |
| `tests/test_kafka_producer.py` | Kafka producer logic, message serialization, topic configuration |
| `tests/test_data_validation.py` | Data quality rules, schema validation |
| `tests/test_warehouse_sql.py` | Warehouse DDL, star-schema integrity, aggregation queries |
| `tests/test_docker_infrastructure.py` | Docker Compose structure, service definitions, port mappings |

## CI/CD Pipeline

The GitHub Actions workflow (`.github/workflows/cicd-pipeline.yml`) runs on every push and PR to `master`/`main`.

| Stage | Job | Details |
|-------|-----|---------|
| **Lint** | `lint` | flake8, black (formatting), isort (imports) |
| **Test** | `python-tests` | Unit tests with pytest |
| **Build** | `docker-build` | Build matrix: `airflow`, `spark`, `kafka-producer`, `dotnet-api` |
| **Validate** | `docker-compose-validation` | Validate `docker-compose.yaml` syntax |
| **Integration** | `integration-test` | Start core services, verify health (Kafka, PostgreSQL, MySQL, Redis) |
| **Gate** | `pipeline-complete` | Aggregates all job results for branch protection |

## Project Structure

```
├── airflow/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── dags/
│       ├── batch_ingestion_dag.py        # Daily batch ETL
│       ├── streaming_monitoring_dag.py   # Kafka health monitoring (every 15 min)
│       ├── streaming_watchdog_dag.py     # Re-submit Spark streaming jobs if dead (every 5 min)
│       ├── kafka_to_bronze_batch_dag.py  # Scheduled Kafka CDC → Iceberg Bronze batch (every 10 min)
│       ├── dbt_orchestration_dag.py      # Hourly: dbt Bronze→Silver→Gold
│       └── warehouse_transform_dag.py    # [DEPRECATED] Legacy Snowflake ETL
├── spark/
│   ├── Dockerfile
│   ├── spark_batch_job.py                # Batch ETL (MinIO → transform → PostgreSQL)
│   ├── spark_streaming_job.py            # CDC Kafka → Iceberg Bronze (orders)
│   ├── spark_streaming_customers_job.py  # CDC Kafka → Iceberg Bronze (customers)
│   ├── spark_batch_customers.py          # One-shot batch: Kafka customers → Iceberg Bronze
│   └── great_expectations/               # Spark-side data quality suites
├── kafka/
│   ├── Dockerfile
│   └── producer.py                       # Sensor data generator
├── debezium/
│   ├── Dockerfile
│   └── connectors/
│       ├── mysql-source.json                                     # MySQL CDC connector config
│       ├── mysql_ecomv2_omni_test_signal_condition_snapshot.json # MySQL incremental snapshot (signal table)
│       ├── postgres_pos_retail_product2_signnal.json             # PostgreSQL CDC connector config
│       └── mongodb_ecopay_signal.json                            # MongoDB CDC connector config
├── dbt/
│   ├── Dockerfile
│   ├── dbt_project.yml
│   ├── profiles.yml                      # Trino adapter config
│   ├── packages.yml
│   ├── macros/
│   │   └── generate_schema_name.sql
│   ├── models/
│   │   ├── bronze/
│   │   │   ├── sources.yml               # Iceberg Bronze sources
│   │   │   ├── orders_raw.sql            # View on Iceberg Bronze table
│   │   │   └── customers_raw.sql
│   │   ├── silver/
│   │   │   ├── orders_silver.sql         # Incremental, merge, dedup
│   │   │   ├── customers_silver.sql
│   │   │   └── schema.yml               # dbt tests (unique, not_null, relationships)
│   │   └── gold/
│   │       ├── fact_orders.sql
│   │       └── agg_daily_revenue.sql
│   └── tests/
│       └── assert_no_negative_amounts.sql
├── trino/
│   ├── config.properties
│   ├── jvm.config
│   ├── aws/                              # AWS deployment config
│   └── catalog/
│       ├── iceberg.properties            # Iceberg REST catalog connector
│       └── postgresql.properties         # Federation with PostgreSQL
├── marquez/
│   └── marquez.yml                       # OpenLineage/Marquez config (Phase 2)
├── snowflake/                            # Legacy Snowflake connector + warehouse DDL
├── governance/
│   └── atlas_stub.py
├── great_expectations/                   # Data quality expectation suites
├── storage/
│   ├── aws_s3_influxdb.py
│   ├── hadoop_batch_processing.py
│   ├── mongodb_streaming.py
│   └── redis_integration.py
├── monitoring/
│   ├── monitoring.py
│   ├── prometheus.yml
│   ├── prometheus_grafana_setup.md
│   └── grafana-deployment-dashboards.json
├── ml/
│   ├── Dockerfile
│   ├── mlflow_tracking.py
│   └── feature_store_stub.py
├── bi_dashboards/
│   └── bi_dashboard.py
├── sample_dotnet_backend/
│   ├── Dockerfile
│   ├── appsettings.json
│   ├── appsettings.Production.json
│   └── src/DataPipelineApi/
│       ├── DataPipelineApi.csproj
│       ├── Program.cs
│       ├── Controllers/                  # 7 controllers
│       ├── Services/                     # 10 services
│       ├── Models/
│       ├── Options/                      # 8 config classes
│       └── HealthChecks/                 # 6 checks
├── scripts/
│   ├── init_db.sql                       # MySQL schema + Debezium user + binlog config
│   ├── init_warehouse.sql                # PostgreSQL warehouse DDL
│   ├── init_mlflow_db.sql                # MLflow backend DB init
│   ├── register_debezium.sh              # POST CDC connector to Debezium REST
│   ├── deploy.sh
│   ├── deploy-blue-green.sh
│   ├── deploy-canary.sh
│   └── setup-advanced-deployments.sh
├── helm/e2e-pipeline/                    # Helm chart (any K8s provider)
│   ├── Chart.yaml
│   ├── values.yaml
│   ├── values-aws.yaml
│   ├── values-gcp.yaml
│   ├── values-azure.yaml
│   ├── values-onprem.yaml
│   └── templates/
├── kubernetes/                           # Raw K8s manifests + Argo Rollouts
├── terraform/                            # AWS IaC (VPC, EKS, RDS, S3)
├── tests/
│   ├── test_pipeline_config.py
│   ├── test_kafka_producer.py
│   ├── test_data_validation.py
│   ├── test_warehouse_sql.py
│   ├── test_snowflake.py
│   └── test_docker_infrastructure.py
├── assets/                               # Architecture diagram images
├── packages/                             # Frontend assets (styles.css, script.js)
├── .github/workflows/cicd-pipeline.yml
├── docker-compose.yaml                   # 30 services
├── docker-compose.lite.yaml              # Core services only (~8GB RAM)
├── docker-compose.ci.yaml
├── .env.example
├── Makefile
├── requirements.txt
├── index.html                            # Landing page
├── ARCHITECTURE.md
├── QUICK_START.md
├── LAKEHOUSE_V2_PLAN.txt                 # V2 upgrade roadmap
└── DEPLOYMENT_STRATEGIES.md
```

## Configuration

All configuration is driven by environment variables defined in `.env.example`.

| Section | Key Variables |
|---------|--------------|
| **PostgreSQL** | `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD` |
| **MySQL** | `MYSQL_DATABASE`, `MYSQL_USER`, `MYSQL_PASSWORD`, `MYSQL_ROOT_PASSWORD` |
| **Kafka** | `KAFKA_BROKER`, `KAFKA_TOPIC`, `KAFKA_ACKS_MODE` |
| **Spark** | `SPARK_MASTER_URL`, `SPARK_DRIVER_MEMORY`, `SPARK_EXECUTOR_MEMORY` |
| **Airflow** | `AIRFLOW__CORE__EXECUTOR`, `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` |
| **MinIO** | `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `MINIO_BUCKET_RAW`, `MINIO_BUCKET_PROCESSED` |
| **Grafana** | `GRAFANA_ADMIN_USER`, `GRAFANA_ADMIN_PASS` |
| **MLflow** | `MLFLOW_TRACKING_URI` |
| **Redis** | `REDIS_HOST`, `REDIS_PORT` |
| **MongoDB** | `MONGODB_URI`, `MONGODB_DB` |
| **Iceberg** | `ICEBERG_REST_URI`, `LAKEHOUSE_BUCKET` |
| **Debezium** | `DEBEZIUM_MYSQL_USER`, `DEBEZIUM_MYSQL_PASSWORD` |
| **Trino** | `TRINO_HOST`, `TRINO_PORT` |
| **OpenLineage** | `OPENLINEAGE_URL`, `OPENLINEAGE_NAMESPACE`, `AIRFLOW__LINEAGE__BACKEND` |

### Debezium Setup

```bash
# 1. Register the MySQL CDC connector
bash scripts/register_debezium.sh

# 2. Check connector status
curl http://localhost:8083/connectors/mysql-orders-source/status | python3 -m json.tool

# 3. Verify CDC topics in AKHQ
# Open http://localhost:8084 → Topics → cdc.source_db.orders
```

### Trino Quick Start

```bash
# Interactive Trino shell
docker exec -it trino trino
> SHOW CATALOGS;
> USE iceberg.bronze;
> SELECT * FROM orders LIMIT 10;

# Verify Iceberg table count
docker exec trino trino --execute "SELECT COUNT(*) FROM iceberg.bronze.orders;"
```

### dbt Setup

```bash
# Run all models: Bronze views → Silver incremental → Gold tables
docker exec dbt dbt run --project-dir /dbt

# Run tests
docker exec dbt dbt test --project-dir /dbt

# Serve dbt docs locally
docker exec dbt dbt docs generate --project-dir /dbt
docker exec dbt dbt docs serve --host 0.0.0.0 --port 8085
# Open http://localhost:8085 for lineage DAG and column docs
```

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/your-feature`)
3. Commit your changes (`git commit -m 'Add your feature'`)
4. Push to the branch (`git push origin feature/your-feature`)
5. Open a Pull Request

## License

This project is licensed under the [MIT License](https://opensource.org/licenses/MIT).

## Acknowledgements

Inspired by and based on the original work by [hoangsonww](https://github.com/hoangsonww):
**[hoangsonww/End-to-End-Data-Pipeline](https://github.com/hoangsonww/End-to-End-Data-Pipeline)**

This repository extends the original with the Lakehouse V2 upgrade — Medallion Architecture (Bronze/Silver/Gold), Debezium CDC, Apache Iceberg, Trino, dbt, Apache Flink, and OpenLineage/Marquez.

---

For questions or feedback, reach out on [GitHub](https://github.com/naomitruong).
