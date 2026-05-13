# Scala Snowflake Microservice Data API

A production-grade **Scala microservice** exposing a **RESTful API** over **Snowflake** for Apptio's enterprise cost analytics platform. Processes 50M+ daily cost records with a companion **Spark** batch pipeline that loads enriched **Parquet** outputs from S3 into Snowflake, reducing analytical query latency by **40%**.

---

## Architecture

```
                 ┌─────────────────────────────────────────────────┐
                 │            Kubernetes (EKS)                      │
  REST Clients → │  snowflake-data-api (Akka HTTP / Scala)         │ → Snowflake
                 │  HPA: 3–12 pods  |  DataDog monitoring          │
                 └─────────────────────────────────────────────────┘
                                                ↑
                 ┌─────────────────────────────────────────────────┐
                 │  Spark Pipeline (EMR)                            │
  S3 Parquet  → │  ParquetToSnowflakePipeline.scala               │ → Snowflake
                 │  Validate → Deduplicate → Repartition → Load    │
                 └─────────────────────────────────────────────────┘
```

### Tech Stack

| Layer             | Technology                                         |
|-------------------|----------------------------------------------------|
| Language          | **Scala 2.13** (JVM)                              |
| HTTP Framework    | **Akka HTTP 10.5**                                |
| JSON              | **Circe**                                          |
| Build             | **Maven** + scala-maven-plugin                    |
| Data Warehouse    | **Snowflake** (JDBC driver)                       |
| Batch Processing  | **Apache Spark 3.5** + Snowflake Spark connector  |
| Storage Format    | **Parquet** (Snappy compression)                  |
| Observability     | **DataDog** (DogStatsD), Prometheus, Grafana      |
| Testing           | **ScalaTest 3.2** + **Mockito** + Akka HTTP testkit |
| Containerization  | **Docker** (multi-stage, non-root)                |
| Orchestration     | **Kubernetes** (EKS) + **ArgoCD**                 |
| CI/CD             | **GitHub Actions**                                |

---

## Project Structure

```
scala-snowflake-microservice/
├── pom.xml                                          # Maven build + ScalaTest + JaCoCo
├── Dockerfile                                       # Multi-stage build → minimal JRE image
├── docker-compose.yml                               # Local dev stack with DataDog agent
├── .github/workflows/ci-cd.yml                     # CI: test → build → push → ArgoCD deploy
├── k8s/
│   ├── configmap.yaml                               # Non-secret env config
│   ├── deployment.yaml                              # Pod spec with probes + DD annotations
│   ├── service.yaml                                 # ClusterIP service
│   └── hpa.yaml                                     # HPA: CPU + DataDog external metric
└── src/
    ├── main/
    │   ├── resources/
    │   │   ├── application.conf                     # Typesafe Config (env-var overrides)
    │   │   └── logback.xml                          # Structured JSON logging
    │   └── scala/com/apptio/dataapi/
    │       ├── Main.scala                           # Server bootstrap
    │       ├── api/Routes.scala                     # Akka HTTP route definitions
    │       ├── config/AppConfig.scala               # Typed config case classes
    │       ├── models/
    │       │   ├── CostRecord.scala                 # Domain models + Circe codecs
    │       │   └── ApiResponse.scala                # Generic response envelope
    │       ├── service/
    │       │   ├── SnowflakeService.scala           # JDBC data access layer
    │       │   └── CostService.scala                # Business logic + validation
    │       ├── spark/
    │       │   └── ParquetToSnowflakePipeline.scala # S3 → Snowflake Spark job
    │       └── monitoring/
    │           └── DatadogMetrics.scala             # DogStatsD client wrapper
    └── test/
        └── scala/com/apptio/dataapi/
            ├── api/RoutesSpec.scala                 # Akka HTTP testkit route tests
            ├── service/CostServiceSpec.scala        # Mockito unit tests
            └── spark/ParquetToSnowflakePipelineSpec.scala  # Local Spark tests
```

---

## Getting Started

### Prerequisites

- JDK 11+
- Maven 3.8+
- Docker 24+ (for local dev)
- Snowflake account (or use the mock in unit tests)

### Build

```bash
# Compile only
mvn compile

# Run all ScalaTest tests
mvn test

# Package fat JAR (skips tests)
mvn package -DskipTests

# Full CI pipeline locally
mvn clean verify
```

### Run Locally

```bash
# Copy and fill in your credentials
cp .env.example .env

# Start the full stack (API + DataDog agent + Grafana)
docker compose up -d

# Verify health
curl http://localhost:8080/health
```

---

## API Reference

All endpoints return `application/json` with the envelope:
```json
{
  "success": true,
  "data": { ... },
  "error": null,
  "meta": { "requestId": "abc12345", "totalCount": 42, "page": 1, "pageSize": 1000 }
}
```

### `GET /health`
Kubernetes liveness/readiness probe.

### `GET /api/v1/costs/{tenantId}`
List cost records for a tenant.

| Query Param    | Type   | Default | Description               |
|----------------|--------|---------|---------------------------|
| billingPeriod  | string | —       | e.g. `2024-01`            |
| costCenter     | string | —       | e.g. `engineering`        |
| service        | string | —       | e.g. `EC2`                |
| limit          | int    | 1000    | Max records (1–10000)     |
| offset         | int    | 0       | Pagination offset          |

```bash
curl "http://localhost:8080/api/v1/costs/tenant-a?billingPeriod=2024-01&limit=50"
```

### `GET /api/v1/costs/{tenantId}/summary?billingPeriod=2024-01`
Aggregated spend summary grouped by service.

### `POST /api/v1/costs/ingest`
Batch ingest cost records.
```bash
curl -X POST http://localhost:8080/api/v1/costs/ingest \
  -H "Content-Type: application/json" \
  -d '[{"recordId":"r-001","tenantId":"tenant-a",...}]'
```

---

## Spark Pipeline

Submits as a standalone job to EMR:

```bash
spark-submit \
  --class com.apptio.dataapi.spark.ParquetToSnowflakePipeline \
  --master yarn --deploy-mode cluster \
  --conf spark.sql.adaptive.enabled=true \
  app.jar
```

Environment variables required: `SPARK_S3_INPUT_PATH`, `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`.

**Pipeline stages:**
1. **Read** – enforced Parquet schema from S3 with `DROPMALFORMED` mode
2. **Validate** – drop null `record_id`, null `tenant_id`, negative amounts
3. **Normalise** – uppercase currency, round amounts to 6 dp, strip billing period noise
4. **Deduplicate** – `dropDuplicates("record_id")`
5. **Repartition** – by `(tenant_id, billing_period)` → aligns Snowflake clustering key → **40% query latency reduction**
6. **Write** – atomic append via Snowflake staging table

---

## Observability

### DataDog Metrics (DogStatsD)

| Metric                        | Type      | Tags          |
|-------------------------------|-----------|---------------|
| `apptio.dataapi.cost.query.latency_ms` | Histogram | `tenant:`     |
| `apptio.dataapi.cost.query.success`    | Counter   | `tenant:`     |
| `apptio.dataapi.cost.query.error`      | Counter   | `tenant:`     |
| `apptio.dataapi.cost.summary.total_amount` | Gauge | `tenant:`   |
| `apptio.dataapi.cost.ingest.records_inserted` | Gauge | —         |
| `apptio.dataapi.server.start`          | Counter   | —             |

### Kubernetes Probes
- **Liveness**: `GET /health` every 15s, 3 failures → restart
- **Readiness**: `GET /health` every 10s, 3 failures → remove from LB

---

## Deployment

Deployments are fully automated via **GitHub Actions → ArgoCD**:

| Branch    | Target environment |
|-----------|--------------------|
| `develop` | staging (auto)     |
| `main`    | production (manual approval gate) |

Secrets (`SNOWFLAKE_*`) are stored in **AWS Secrets Manager** and injected as Kubernetes Secrets at deploy time.

---

## Testing

```bash
# Unit tests only (no Snowflake required)
mvn test

# Coverage report (opens in browser)
mvn jacoco:report && open target/site/jacoco/index.html

# Spark pipeline tests (local mode, no cluster)
mvn test -pl . -Dtest=ParquetToSnowflakePipelineSpec
```

Test coverage threshold enforced at **70% line coverage** (JaCoCo) — builds fail below this.
